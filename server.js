require("dotenv").config();

const express = require("express");
const crypto = require("crypto");

const app = express();
app.use(express.json({ limit: "1mb" }));

// ==================================================
// 1. CONFIGURATION
// ==================================================

const PORT = process.env.PORT || 3000;

const HUBSPOT_TOKEN = process.env.HUBSPOT_ACCESS_TOKEN;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;

const HUBSPOT_API = "https://api.hubapi.com";

const MAX_RETRIES = 5;
const MAX_QUEUE_SIZE = 10000;
const REQUEST_TIMEOUT = 30000;
const BETWEEN_JOBS_DELAY = 500;

const RETRY_BASE_DELAY = 3000;
const MAX_HISTORY = 5000;

if (!HUBSPOT_TOKEN) {
    throw new Error("HUBSPOT_ACCESS_TOKEN is missing");
}

if (!WEBHOOK_SECRET) {
    throw new Error("WEBHOOK_SECRET is missing");
}

// ==================================================
// 2. DEBUG LOGGER
// ==================================================

function log(level, step, message, extra = {}) {

    const entry = {
        timestamp: new Date().toISOString(),
        level,
        step,
        message,
        ...extra
    };

    console.log(JSON.stringify(entry));
}

function maskMobile(mobile) {
    return `******${String(mobile || "").slice(-4)}`;
}

// ==================================================
// 3. QUEUE SYSTEM
// ==================================================

const queue = [];

const jobHistory = new Map();
const idempotencyKeys = new Map();

let isProcessing = false;
let activeJob = null;

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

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

// HubSpot date property: midnight UTC in milliseconds
function getHubSpotDateTimestamp() {

    const date = getIndiaDate();

    return String(
        Date.parse(`${date}T00:00:00Z`)
    );

}

// ==================================================
// 5. MOBILE NORMALIZATION
// ==================================================

function normalizeMobile(number) {

    let digits = String(number || "")
        .replace(/\D/g, "");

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
// 7. HUBSPOT API REQUEST WITH FULL DEBUG
// ==================================================

async function hubspotRequest(
    endpoint,
    method = "GET",
    body = null,
    jobId = "SYSTEM"
) {

    const requestId = crypto.randomUUID();

    const url = `${HUBSPOT_API}${endpoint}`;

    log("INFO", "API_REQUEST", "HubSpot API request started", {
        jobId,
        requestId,
        method,
        endpoint
    });

    const startedAt = Date.now();

    let response;

    try {

        response = await fetch(url, {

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
            method,
            endpoint
        });

        throw error;

    }

    const responseText = await response.text();

    let result = {};

    try {
        result = responseText
            ? JSON.parse(responseText)
            : {};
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
            response: result,
            hubspotCorrelationId: result.correlationId || null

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
        resultId: result.id || null,
        totalResults: result.total || null

    });

    return result;

}

// ==================================================
// 8. CONTACT SEARCH BY PROPERTY
// MAXIMUM 4 FILTER GROUPS
// ==================================================

async function searchContactByProperty(
    property,
    mobile,
    jobId
) {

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

    log("INFO", "CONTACT_SEARCH", "Searching HubSpot contacts", {

        jobId,
        property,
        filterGroupCount: filterGroups.length,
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
                "mobilephone"
            ],

            limit: 100
        },

        jobId

    );

    log("INFO", "CONTACT_SEARCH_RESULT", "Contact search completed", {

        jobId,
        property,
        resultsFound: result.results?.length || 0

    });

    return result.results || [];

}

// ==================================================
// 9. FIND EXISTING CONTACT
// ==================================================

async function findContact(mobile, jobId) {

    const digits = normalizeMobile(mobile);

    if (digits.length !== 10) {
        throw new Error("Invalid Indian mobile number");
    }

    log("INFO", "CONTACT_LOOKUP", "Starting contact lookup", {

        jobId,
        mobile: maskMobile(digits)

    });

    // Search phone
    const phoneResults = await searchContactByProperty(
        "phone",
        digits,
        jobId
    );

    let contact = phoneResults.find(item => {

        return normalizeMobile(
            item.properties?.phone
        ) === digits;

    });

    if (contact) {

        log("SUCCESS", "CONTACT_FOUND", "Contact found using phone", {

            jobId,
            contactId: contact.id

        });

        return contact;

    }

    // Search mobilephone
    const mobileResults = await searchContactByProperty(
        "mobilephone",
        digits,
        jobId
    );

    contact = mobileResults.find(item => {

        return normalizeMobile(
            item.properties?.mobilephone
        ) === digits;

    });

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
// 10. CREATE NEW CONTACT
// ==================================================

async function createContact(data, jobId) {

    log("INFO", "CREATE_CONTACT", "Creating new HubSpot contact", {

        jobId,
        mobile: maskMobile(data.mobile)

    });

    const name = splitName(data.name);

    // Email = mobile number + @neomail.com
    const email = `${data.mobile}@neomail.com`;

    const contact = await hubspotRequest(

        "/crm/v3/objects/contacts",

        "POST",

        {
            properties: {

                firstname: name.firstname,

                lastname: name.lastname,

                phone: `+91${data.mobile}`,

                email: email,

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
        email: email,
        wa_creative: "purch"

    });

    return contact;

}

// ==================================================
// 11. UPDATE EXISTING CONTACT DATE ONLY
// ==================================================

async function updateContactDate(contactId, jobId) {

    log("INFO", "DATE_UPDATE", "Updating only date_whatsapp", {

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
        contactId,
        date: getIndiaDate()

    });

    return result;

}

// ==================================================
// 12. CREATE NOTE AND ASSOCIATE WITH CONTACT
// SINGLE API REQUEST
// ==================================================

async function createHubSpotNote(contactId, data, jobId) {

    log("INFO", "NOTE_CREATE", "Creating WhatsApp button click note", {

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

            // Note is associated with contact during creation
            associations: [

                {
                    to: {
                        id: String(contactId)
                    },

                    types: [
                        {
                            associationCategory: "HUBSPOT_DEFINED",
                            associationTypeId: 202
                        }
                    ]
                }

            ]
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
// 13. PROCESS ONE CONTACT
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

        log("INFO", "STEP_1", "Finding existing contact", {
            jobId
        });

        const existingContact = await findContact(
            data.mobile,
            jobId
        );

        if (existingContact) {

            context.contactId = existingContact.id;
            context.action = "updated";

            log("SUCCESS", "STEP_1_COMPLETE", "Existing contact identified", {

                jobId,
                contactId: context.contactId

            });

        } else {

            log("INFO", "STEP_1_CREATE", "Contact not found, creating new contact", {
                jobId
            });

            const newContact = await createContact(
                data,
                jobId
            );

            context.contactId = newContact.id;
            context.action = "created";
            context.dateUpdated = true;

            log("SUCCESS", "STEP_1_COMPLETE", "New contact created", {

                jobId,
                contactId: context.contactId

            });

        }

    }

    const contactId = context.contactId;

    // STEP 2: Update existing contact date only
    if (
        context.action === "updated" &&
        !context.dateUpdated
    ) {

        log("INFO", "STEP_2", "Updating existing contact WhatsApp date", {
            jobId,
            contactId
        });

        await updateContactDate(contactId, jobId);

        context.dateUpdated = true;

        log("SUCCESS", "STEP_2_COMPLETE", "Date update completed", {
            jobId,
            contactId
        });

    }

    // STEP 3: Create note and associate
    if (!context.noteId) {

        log("INFO", "STEP_3", "Creating HubSpot note", {
            jobId,
            contactId
        });

        const note = await createHubSpotNote(
            contactId,
            data,
            jobId
        );

        context.noteId = note.id;
        context.noteAssociated = true;

        log("SUCCESS", "STEP_3_COMPLETE", "Note creation completed", {

            jobId,
            contactId,
            noteId: note.id

        });

    }

    // STEP 4: Complete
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
// 14. RETRYABLE ERROR CHECK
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
// 15. PROCESS WITH RETRY
// ==================================================

async function processWithRetry(job) {

    for (
        let attempt = 1;
        attempt <= MAX_RETRIES;
        attempt++
    ) {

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

            if (
                attempt === MAX_RETRIES ||
                !isRetryable(error)
            ) {

                log("ERROR", "JOB_RETRY_STOPPED", "Job cannot be retried further", {

                    jobId: job.id,

                    status: error.status || null,

                    attempt

                });

                throw error;

            }

            const delay = error.retryAfterMs ||
                (RETRY_BASE_DELAY * Math.pow(2, attempt - 1));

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
// 16. SAVE JOB HISTORY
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
// 17. QUEUE PROCESSOR - CONCURRENCY 1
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

            log("INFO", "QUEUE_JOB_START", "Starting next queued job", {

                jobId: job.id,

                remainingJobs: queue.length

            });

            try {

                const result = await processWithRetry(job);

                job.status = "completed";

                job.result = result;

                job.error = null;

                log("SUCCESS", "QUEUE_JOB_COMPLETED", "Job completed successfully", {

                    jobId: job.id,

                    contactId: result.contactId,

                    noteId: result.noteId

                });

            } catch (error) {

                job.status = "failed";

                job.error = error.message;

                log("ERROR", "QUEUE_JOB_FAILED", "Job permanently failed", {

                    jobId: job.id,

                    error: error.message,

                    endpoint: error.endpoint || null,

                    status: error.status || null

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

        log("INFO", "QUEUE_WORKER_IDLE", "Queue worker finished", {

            pendingJobs: queue.length

        });

        if (queue.length > 0) {
            setImmediate(processQueue);
        }

    }

}

// ==================================================
// 18. ADD JOB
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

    log("SUCCESS", "QUEUE_JOB_ADDED", "New job added to queue", {

        jobId: job.id,

        position: queue.length + (activeJob ? 1 : 0),

        pendingJobs: queue.length

    });

    setImmediate(processQueue);

    return job;

}

// ==================================================
// 19. WEBHOOK AUTHENTICATION
// ==================================================

function authenticateWebhook(req) {

    const supplied = String(
        req.headers["x-webhook-secret"] || ""
    );

    const expectedBuffer = Buffer.from(WEBHOOK_SECRET);
    const suppliedBuffer = Buffer.from(supplied);

    if (expectedBuffer.length !== suppliedBuffer.length) {
        return false;
    }

    return crypto.timingSafeEqual(
        expectedBuffer,
        suppliedBuffer
    );

}

// ==================================================
// 20. MSG91 WEBHOOK
// ==================================================

app.post("/webhook", (req, res) => {

    const receivedAt = new Date().toISOString();

    try {

        log("INFO", "WEBHOOK_RECEIVED", "Incoming webhook received", {

            receivedAt,

            bodyKeys: Object.keys(req.body || {})

        });

        // Authentication
        if (!authenticateWebhook(req)) {

            log("ERROR", "AUTH_FAILED", "Invalid webhook secret", {});

            return res.status(401).json({

                status: "error",

                message: "Unauthorized"

            });

        }

        log("SUCCESS", "AUTH_SUCCESS", "Webhook authenticated", {});

        const body = req.body || {};

        const mobile = normalizeMobile(body.mobile);

        if (mobile.length !== 10) {

            log("ERROR", "VALIDATION_FAILED", "Invalid mobile number", {});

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

        log("INFO", "WEBHOOK_VALIDATED", "Incoming data validated", {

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

            log("WARN", "DUPLICATE_REQUEST", "Duplicate request ignored", {

                requestId,

                jobId: idempotencyKeys.get(requestId)

            });

            return res.status(202).json({

                status: "duplicate",

                jobId: idempotencyKeys.get(requestId),

                message: "Request already received"

            });

        }

        // Add to queue
        const job = addToQueue(data, requestId);

        if (requestId) {

            idempotencyKeys.set(requestId, job.id);

            while (idempotencyKeys.size > MAX_HISTORY) {
                idempotencyKeys.delete(
                    idempotencyKeys.keys().next().value
                );
            }

        }

        log("SUCCESS", "WEBHOOK_ACCEPTED", "Webhook accepted successfully", {

            jobId: job.id,

            position: queue.length + (activeJob ? 1 : 0)

        });

        return res.status(202).json({

            status: "queued",

            jobId: job.id,

            message: "Contact added to processing queue"

        });

    } catch (error) {

        log("ERROR", "WEBHOOK_ERROR", error.message, {});

        return res.status(500).json({

            status: "error",

            message: error.message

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

        uptime: process.uptime()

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
// 24. MANUAL RETRY FAILED JOB
// ==================================================

app.post("/retry/:id", (req, res) => {

    try {

        if (!authenticateWebhook(req)) {

            return res.status(401).json({

                status: "error",

                message: "Unauthorized"

            });

        }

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

        log("INFO", "MANUAL_RETRY", "Failed job manually requeued", {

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

            message: error.message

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

        message: error.message

    });

});

// ==================================================
// 26. START SERVER
// ==================================================

const server = app.listen(PORT, () => {

    log("SUCCESS", "SERVER_START", "Spandan HubSpot server started", {

        port: PORT,

        queue: "FIFO",

        concurrency: 1,

        redis: false,

        debug: true

    });

});

server.on("error", error => {

    log("ERROR", "SERVER_START_ERROR", error.message);

});
