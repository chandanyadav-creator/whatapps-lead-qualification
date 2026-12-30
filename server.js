require("dotenv").config();

const express = require("express");
const crypto = require("crypto");

const app = express();
app.disable("x-powered-by");
app.use(express.json({ limit: "1mb" }));

// ==================================================
// 1. CONFIGURATION
// ==================================================

const PORT = process.env.PORT || 3000;
const HUBSPOT_TOKEN = process.env.HUBSPOT_ACCESS_TOKEN;
const HUBSPOT_API = "https://api.hubapi.com";

const MAX_RETRIES = 5;
const MAX_QUEUE_SIZE = 10000;
const REQUEST_TIMEOUT = 30000;
const BETWEEN_JOBS_DELAY = 500;
const RETRY_BASE_DELAY = 3000;
const MAX_HISTORY = 5000;

// Basic public webhook rate limit
const RATE_LIMIT_WINDOW = 60 * 1000;
const RATE_LIMIT_MAX = 60;

if (!HUBSPOT_TOKEN) {
    throw new Error("HUBSPOT_ACCESS_TOKEN is missing");
}

// ==================================================
// 2. LOGGER
// ==================================================

function log(level, step, message, extra = {}) {
    console.log(JSON.stringify({
        timestamp: new Date().toISOString(),
        level,
        step,
        message,
        ...extra
    }));
}

function maskMobile(mobile) {
    return `******${String(mobile || "").slice(-4)}`;
}

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

// ==================================================
// 3. QUEUE & HISTORY
// ==================================================

const queue = [];
const jobHistory = new Map();
const idempotencyKeys = new Map();
const rateLimitStore = new Map();

let isProcessing = false;
let activeJob = null;

// ==================================================
// 4. INDIA DATE
// ==================================================

function getIndiaDate() {
    return new Intl.DateTimeFormat("en-CA", {
        timeZone: "Asia/Kolkata",
        year: "numeric",
        month: "2-digit",
        day: "2-digit"
    }).format(new Date());
}

function getHubSpotDateTimestamp() {
    return String(Date.parse(`${getIndiaDate()}T00:00:00Z`));
}

// ==================================================
// 5. MOBILE NORMALIZATION
// ==================================================

function normalizeMobile(number) {
    let digits = String(number || "").replace(/\D/g, "");

    if (digits.startsWith("91") && digits.length === 12) {
        digits = digits.slice(2);
    }

    if (digits.startsWith("0") && digits.length === 11) {
        digits = digits.slice(1);
    }

    return digits;
}

// ==================================================
// 6. NAME SPLIT
// ==================================================

function splitName(fullName) {
    const parts = String(fullName || "")
        .trim()
        .split(/\s+/)
        .filter(Boolean);

    return {
        firstname: parts[0] || "",
        lastname: parts.slice(1).join(" ")
    };
}

// ==================================================
// 7. BASIC RATE LIMIT
// ==================================================

function rateLimit(req, res, next) {
    const ip = req.ip || req.socket.remoteAddress || "unknown";
    const now = Date.now();

    let entry = rateLimitStore.get(ip);

    if (!entry || now > entry.resetAt) {
        entry = {
            count: 0,
            resetAt: now + RATE_LIMIT_WINDOW
        };
    }

    entry.count++;
    rateLimitStore.set(ip, entry);

    if (entry.count > RATE_LIMIT_MAX) {
        log("WARN", "RATE_LIMITED", "Request rate limit exceeded", {
            ip,
            count: entry.count
        });

        return res.status(429).json({
            status: "error",
            message: "Too many requests. Try again later."
        });
    }

    next();
}

// Periodically clean expired rate-limit entries
const rateLimitCleanup = setInterval(() => {
    const now = Date.now();

    for (const [ip, entry] of rateLimitStore.entries()) {
        if (now > entry.resetAt) {
            rateLimitStore.delete(ip);
        }
    }
}, 5 * 60 * 1000);

rateLimitCleanup.unref();

// ==================================================
// 8. HUBSPOT API REQUEST
// ==================================================

async function hubspotRequest(
    endpoint,
    method = "GET",
    body = null,
    jobId = "SYSTEM"
) {
    const requestId = crypto.randomUUID();
    const startedAt = Date.now();

    log("INFO", "API_REQUEST", "HubSpot request started", {
        jobId,
        requestId,
        method,
        endpoint
    });

    let response;

    try {
        response = await fetch(`${HUBSPOT_API}${endpoint}`, {
            method,
            headers: {
                Authorization: `Bearer ${HUBSPOT_TOKEN}`,
                "Content-Type": "application/json",
                "X-Request-ID": requestId
            },
            body: body ? JSON.stringify(body) : undefined,
            signal: AbortSignal.timeout(REQUEST_TIMEOUT)
        });
    } catch (error) {
        log("ERROR", "API_NETWORK_ERROR", error.message, {
            jobId,
            requestId,
            endpoint
        });
        throw error;
    }

    const responseText = await response.text();

    let result = {};

    try {
        result = responseText ? JSON.parse(responseText) : {};
    } catch {
        result = { message: responseText };
    }

    const duration = Date.now() - startedAt;

    if (!response.ok) {
        log("ERROR", "API_RESPONSE_ERROR", "HubSpot API failed", {
            jobId,
            requestId,
            method,
            endpoint,
            status: response.status,
            duration,
            response: result
        });

        const error = new Error(
            `HubSpot API Error ${response.status}: ${result.message || "Unknown error"}`
        );

        error.status = response.status;
        error.body = result;
        error.endpoint = endpoint;

        const retryAfter = response.headers.get("retry-after");
        error.retryAfterMs = retryAfter
            ? Number(retryAfter) * 1000
            : null;

        throw error;
    }

    log("SUCCESS", "API_RESPONSE", "HubSpot API successful", {
        jobId,
        requestId,
        method,
        endpoint,
        status: response.status,
        duration,
        resultId: result.id || null
    });

    return result;
}

// ==================================================
// 9. CONTACT SEARCH
// ==================================================

async function searchContactByProperty(property, mobile, jobId) {
    const variants = [
        mobile,
        `+91${mobile}`,
        `91${mobile}`,
        `0${mobile}`
    ];

    const filterGroups = variants.map(value => ({
        filters: [{
            propertyName: property,
            operator: "EQ",
            value
        }]
    }));

    log("INFO", "CONTACT_SEARCH", "Searching HubSpot contact", {
        jobId,
        property,
        mobile: maskMobile(mobile)
    });

    const result = await hubspotRequest(
        "/crm/v3/objects/contacts/search",
        "POST",
        {
            filterGroups,
            properties: [
                "firstname",
                "lastname",
                "phone",
                "mobilephone",
                "email"
            ],
            limit: 100
        },
        jobId
    );

    return result.results || [];
}

// ==================================================
// 10. FIND EXISTING CONTACT
// ==================================================

async function findContact(mobile, jobId) {
    const digits = normalizeMobile(mobile);

    if (digits.length !== 10) {
        throw new Error("Invalid Indian mobile number");
    }

    log("INFO", "CONTACT_LOOKUP", "Contact lookup started", {
        jobId,
        mobile: maskMobile(digits)
    });

    const phoneResults = await searchContactByProperty(
        "phone",
        digits,
        jobId
    );

    let contact = phoneResults.find(item =>
        normalizeMobile(item.properties?.phone) === digits
    );

    if (contact) {
        log("SUCCESS", "CONTACT_FOUND", "Contact found using phone", {
            jobId,
            contactId: contact.id
        });
        return contact;
    }

    const mobileResults = await searchContactByProperty(
        "mobilephone",
        digits,
        jobId
    );

    contact = mobileResults.find(item =>
        normalizeMobile(item.properties?.mobilephone) === digits
    );

    if (contact) {
        log("SUCCESS", "CONTACT_FOUND", "Contact found using mobilephone", {
            jobId,
            contactId: contact.id
        });
        return contact;
    }

    log("INFO", "CONTACT_NOT_FOUND", "No existing contact found", {
        jobId,
        mobile: maskMobile(digits)
    });

    return null;
}

// ==================================================
// 11. CREATE NEW CONTACT
// ==================================================

async function createContact(data, jobId) {
    log("INFO", "CREATE_CONTACT", "Creating new HubSpot contact", {
        jobId,
        mobile: maskMobile(data.mobile)
    });

    const name = splitName(data.name);
    const email = `${data.mobile}@neomail.com`;

    const contact = await hubspotRequest(
        "/crm/v3/objects/contacts",
        "POST",
        {
            properties: {
                firstname: name.firstname,
                lastname: name.lastname,
                phone: `+91${data.mobile}`,
                email,
                date_whatsapp: getHubSpotDateTimestamp(),
                custom_offline_sources_trail: "Purchased Data",
                wa_creative: "purch"
            }
        },
        jobId
    );

    log("SUCCESS", "CONTACT_CREATED", "New contact created", {
        jobId,
        contactId: contact.id,
        email,
        wa_creative: "purch"
    });

    return contact;
}

// ==================================================
// 12. UPDATE EXISTING CONTACT DATE ONLY
// ==================================================

async function updateContactDate(contactId, jobId) {
    log("INFO", "DATE_UPDATE", "Updating date_whatsapp", {
        jobId,
        contactId,
        date: getIndiaDate()
    });

    const result = await hubspotRequest(
        `/crm/v3/objects/contacts/${encodeURIComponent(contactId)}`,
        "PATCH",
        {
            properties: {
                date_whatsapp: getHubSpotDateTimestamp()
            }
        },
        jobId
    );

    log("SUCCESS", "DATE_UPDATED", "WhatsApp date updated", {
        jobId,
        contactId
    });

    return result;
}
// ==================================================
// 13. CREATE HUBSPOT NOTE
// ==================================================

async function createHubSpotNote(contactId, data, jobId) {
    log("INFO", "NOTE_CREATE", "Creating WhatsApp click note", {
        jobId,
        contactId,
        button: data.template,
        day: data.day,
        time: data.time
    });

    const noteBody = [
        "WhatsApp Button Click Details",
        "",
        `Button Clicked: ${data.template || "Not provided"}`,
        `Day: ${data.day || "Not provided"}`,
        `Time: ${data.time || "Not provided"}`,
        "",
        `Mobile: +91${data.mobile}`,
        `Received Date: ${getIndiaDate()}`
    ].join("\n");

    const note = await hubspotRequest(
        "/crm/v3/objects/notes",
        "POST",
        {
            properties: {
                hs_note_body: noteBody,
                hs_timestamp: String(Date.now())
            },
            associations: [{
                to: {
                    id: String(contactId)
                },
                types: [{
                    associationCategory: "HUBSPOT_DEFINED",
                    associationTypeId: 202
                }]
            }]
        },
        jobId
    );

    log("SUCCESS", "NOTE_CREATED", "Note created and associated", {
        jobId,
        noteId: note.id,
        contactId
    });

    return note;
}

// ==================================================
// 14. PROCESS ONE CONTACT
// ==================================================

async function processContact(job) {
    const data = job.data;
    const context = job.context;
    const jobId = job.id;

    log("INFO", "PROCESS_START", "Contact processing started", {
        jobId,
        mobile: maskMobile(data.mobile)
    });

    // STEP 1: Find or create contact
    if (!context.contactId) {
        const existingContact = await findContact(data.mobile, jobId);

        if (existingContact) {
            context.contactId = existingContact.id;
            context.action = "updated";

            log("SUCCESS", "CONTACT_FOUND", "Existing contact identified", {
                jobId,
                contactId: context.contactId
            });
        } else {
            const newContact = await createContact(data, jobId);

            context.contactId = newContact.id;
            context.action = "created";
            context.dateUpdated = true;

            log("SUCCESS", "CONTACT_CREATED", "New contact identified", {
                jobId,
                contactId: context.contactId
            });
        }
    }

    const contactId = context.contactId;

    // STEP 2: Update existing contact date only
    if (context.action === "updated" && !context.dateUpdated) {
        await updateContactDate(contactId, jobId);
        context.dateUpdated = true;
    }

    // STEP 3: Create note
    if (!context.noteId) {
        const note = await createHubSpotNote(contactId, data, jobId);

        context.noteId = note.id;
        context.noteAssociated = true;
    }

    const result = {
        status: "success",
        action: context.action,
        contactId,
        noteId: context.noteId,
        date: getIndiaDate()
    };

    log("SUCCESS", "PROCESS_COMPLETE", "All steps completed", {
        jobId,
        ...result
    });

    return result;
}

// ==================================================
// 15. RETRYABLE ERROR CHECK
// ==================================================

function isRetryable(error) {
    const status = error.status;

    if (!status) return true;

    return (
        status === 408 ||
        status === 429 ||
        status === 477 ||
        status >= 500
    );
}

// ==================================================
// 16. PROCESS WITH RETRY
// ==================================================

async function processWithRetry(job) {
    for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
        job.attempts = attempt;

        log("INFO", "JOB_ATTEMPT", "Processing job attempt", {
            jobId: job.id,
            attempt,
            maxRetries: MAX_RETRIES
        });

        try {
            return await processContact(job);
        } catch (error) {
            log("ERROR", "JOB_ATTEMPT_FAILED", error.message, {
                jobId: job.id,
                attempt,
                status: error.status || null,
                endpoint: error.endpoint || null,
                response: error.body || null
            });

            if (attempt === MAX_RETRIES || !isRetryable(error)) {
                log("ERROR", "JOB_RETRY_STOPPED", "Retry stopped", {
                    jobId: job.id,
                    attempt,
                    status: error.status || null
                });

                throw error;
            }

            const delay = error.retryAfterMs ||
                RETRY_BASE_DELAY * Math.pow(2, attempt - 1);

            log("WARN", "JOB_RETRY_WAIT", "Waiting before retry", {
                jobId: job.id,
                nextAttempt: attempt + 1,
                delayMs: delay
            });

            await sleep(delay);
        }
    }
}

// ==================================================
// 17. SAVE JOB HISTORY
// ==================================================

function saveJobHistory(job) {
    jobHistory.set(job.id, {
        id: job.id,
        data: job.data,
        context: { ...job.context },
        status: job.status,
        attempts: job.attempts,
        result: job.result || null,
        error: job.error || null,
        createdAt: job.createdAt,
        completedAt: job.completedAt || null
    });

    while (jobHistory.size > MAX_HISTORY) {
        const oldest = jobHistory.keys().next().value;
        jobHistory.delete(oldest);
    }
}

// ==================================================
// 18. FIFO QUEUE PROCESSOR
// ==================================================

async function processQueue() {
    if (isProcessing) return;

    isProcessing = true;

    log("INFO", "QUEUE_WORKER", "Queue worker started", {
        pendingJobs: queue.length
    });

    try {
        while (queue.length > 0) {
            const job = queue.shift();

            activeJob = job;
            job.status = "processing";
            job.startedAt = new Date().toISOString();

            saveJobHistory(job);

            log("INFO", "QUEUE_JOB_START", "Starting queued job", {
                jobId: job.id,
                remainingJobs: queue.length
            });

            try {
                const result = await processWithRetry(job);

                job.status = "completed";
                job.result = result;
                job.error = null;

                log("SUCCESS", "QUEUE_JOB_COMPLETED", "Job completed", {
                    jobId: job.id,
                    contactId: result.contactId,
                    noteId: result.noteId
                });
            } catch (error) {
                job.status = "failed";
                job.error = error.message;

                log("ERROR", "QUEUE_JOB_FAILED", "Job failed", {
                    jobId: job.id,
                    error: error.message,
                    status: error.status || null,
                    endpoint: error.endpoint || null
                });
            }

            job.completedAt = new Date().toISOString();

            saveJobHistory(job);
            activeJob = null;

            await sleep(BETWEEN_JOBS_DELAY);
        }
    } finally {
        isProcessing = false;
        activeJob = null;

        log("INFO", "QUEUE_WORKER_IDLE", "Queue worker idle", {
            pendingJobs: queue.length
        });

        if (queue.length > 0) {
            setImmediate(processQueue);
        }
    }
}

// ==================================================
// 19. ADD JOB
// ==================================================

function addToQueue(data, requestId = "") {
    if (queue.length >= MAX_QUEUE_SIZE) {
        throw new Error("Queue is full");
    }

    const job = {
        id: crypto.randomUUID(),
        requestId,
        data,
        context: {
            contactId: null,
            action: null,
            dateUpdated: false,
            noteId: null,
            noteAssociated: false
        },
        status: "waiting",
        attempts: 0,
        createdAt: new Date().toISOString()
    };

    queue.push(job);
    saveJobHistory(job);

    log("SUCCESS", "QUEUE_JOB_ADDED", "New job added", {
        jobId: job.id,
        position: queue.length + (activeJob ? 1 : 0),
        pendingJobs: queue.length
    });

    setImmediate(processQueue);

    return job;
}
// ==================================================
// 20. MSG91 WEBHOOK - NO WEBHOOK SECRET
// ==================================================

app.post("/webhook", rateLimit, (req, res) => {
    const receivedAt = new Date().toISOString();

    try {
        log("INFO", "WEBHOOK_RECEIVED", "Incoming webhook received", {
            receivedAt,
            bodyKeys: Object.keys(req.body || {})
        });

        const body = req.body || {};

        const mobile = normalizeMobile(body.mobile);

        if (mobile.length !== 10) {
            log("ERROR", "VALIDATION_FAILED", "Invalid mobile number");

            return res.status(400).json({
                status: "error",
                message: "Valid 10-digit Indian mobile required"
            });
        }

        const data = {
            name: String(body.name || "").trim(),
            mobile,
            day: String(body.day || "").trim(),
            time: String(body.time || "").trim(),
            template: String(
                body.template || "Unknown Button"
            ).trim()
        };

        log("INFO", "WEBHOOK_VALIDATED", "Webhook data validated", {
            mobile: maskMobile(mobile),
            nameReceived: Boolean(data.name),
            day: data.day,
            time: data.time,
            template: data.template
        });

        // Idempotency
        const requestId = String(
            body.requestId ||
            req.headers["idempotency-key"] ||
            ""
        ).trim();

        if (requestId && idempotencyKeys.has(requestId)) {
            const existingJobId = idempotencyKeys.get(requestId);

            log("WARN", "DUPLICATE_REQUEST", "Duplicate request ignored", {
                requestId,
                jobId: existingJobId
            });

            return res.status(202).json({
                status: "duplicate",
                jobId: existingJobId,
                message: "Request already received"
            });
        }

        const job = addToQueue(data, requestId);

        if (requestId) {
            idempotencyKeys.set(requestId, job.id);

            while (idempotencyKeys.size > MAX_HISTORY) {
                idempotencyKeys.delete(
                    idempotencyKeys.keys().next().value
                );
            }
        }

        log("SUCCESS", "WEBHOOK_ACCEPTED", "Webhook accepted", {
            jobId: job.id,
            position: queue.length + (activeJob ? 1 : 0)
        });

        return res.status(202).json({
            status: "queued",
            jobId: job.id,
            message: "Contact added to processing queue"
        });

    } catch (error) {
        log("ERROR", "WEBHOOK_ERROR", error.message);

        return res.status(500).json({
            status: "error",
            message: "Webhook processing failed"
        });
    }
});

// ==================================================
// 21. HEALTH CHECK
// ==================================================

app.get("/", (req, res) => {
    res.json({
        status: "running",
        service: "Spandan HubSpot Automation",
        queueEnabled: true,
        processing: isProcessing,
        uptime: process.uptime(),
        timestamp: new Date().toISOString()
    });
});

app.get("/health", (req, res) => {
    res.status(200).json({
        status: "healthy",
        service: "Spandan HubSpot Automation",
        uptime: process.uptime(),
        queueWaiting: queue.length,
        processing: isProcessing,
        timestamp: new Date().toISOString()
    });
});

// ==================================================
// 22. QUEUE STATUS
// ==================================================

app.get("/queue-status", (req, res) => {
    const jobs = [...jobHistory.values()];

    res.json({
        status: "success",
        queue: {
            waiting: queue.length,
            active: activeJob ? 1 : 0,
            completed: jobs.filter(
                job => job.status === "completed"
            ).length,
            failed: jobs.filter(
                job => job.status === "failed"
            ).length
        },
        currentJob: activeJob?.id || null,
        processing: isProcessing,
        uptime: process.uptime()
    });
});

// ==================================================
// 23. JOB DETAILS
// ==================================================

app.get("/job/:id", (req, res) => {
    const job = jobHistory.get(req.params.id);

    if (!job) {
        return res.status(404).json({
            status: "error",
            message: "Job not found"
        });
    }

    res.json(job);
});

// ==================================================
// 24. MANUAL RETRY
// ==================================================

app.post("/retry/:id", (req, res) => {
    try {
        const oldJob = jobHistory.get(req.params.id);

        if (!oldJob || oldJob.status !== "failed") {
            return res.status(404).json({
                status: "error",
                message: "Failed job not found"
            });
        }

        if (queue.length >= MAX_QUEUE_SIZE) {
            return res.status(503).json({
                status: "error",
                message: "Queue is full"
            });
        }

        const newJob = {
            id: crypto.randomUUID(),
            data: oldJob.data,
            context: { ...oldJob.context },
            status: "waiting",
            attempts: 0,
            createdAt: new Date().toISOString()
        };

        queue.push(newJob);
        saveJobHistory(newJob);

        log("INFO", "MANUAL_RETRY", "Failed job requeued", {
            oldJobId: oldJob.id,
            newJobId: newJob.id
        });

        setImmediate(processQueue);

        return res.status(202).json({
            status: "queued",
            jobId: newJob.id,
            message: "Failed job added to queue again"
        });

    } catch (error) {
        log("ERROR", "MANUAL_RETRY_ERROR", error.message);

        return res.status(500).json({
            status: "error",
            message: "Manual retry failed"
        });
    }
});

// ==================================================
// 25. SERVER ERROR HANDLER
// ==================================================

app.use((error, req, res, next) => {
    log("ERROR", "SERVER_ERROR", error.message, {
        path: req.path
    });

    if (res.headersSent) {
        return next(error);
    }

    res.status(400).json({
        status: "error",
        message: "Invalid request"
    });
});

// ==================================================
// 26. START SERVER
// ==================================================

const server = app.listen(PORT, "0.0.0.0", () => {
    log("SUCCESS", "SERVER_START", "Spandan HubSpot server started", {
        port: PORT,
        queue: "FIFO",
        concurrency: 1,
        webhookSecret: false,
        debug: true
    });
});

server.on("error", error => {
    log("ERROR", "SERVER_START_ERROR", error.message);
});

// Graceful shutdown
function shutdown(signal) {
    log("WARN", "SERVER_SHUTDOWN", "Shutdown signal received", {
        signal
    });

    server.close(() => {
        log("INFO", "SERVER_CLOSED", "HTTP server closed");
        process.exit(0);
    });

    setTimeout(() => {
        log("ERROR", "FORCE_SHUTDOWN", "Graceful shutdown timeout");
        process.exit(1);
    }, 10000).unref();
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

process.on("unhandledRejection", error => {
    log("ERROR", "UNHANDLED_REJECTION", error?.message || String(error));
});

process.on("uncaughtException", error => {
    log("FATAL", "UNCAUGHT_EXCEPTION", error.message);
    shutdown("uncaughtException");
});
