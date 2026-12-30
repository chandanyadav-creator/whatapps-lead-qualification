
require("dotenv").config();

const express = require("express");
const crypto = require("crypto");

const app = express();
app.use(express.json({ limit: "1mb" }));

// ============================================
// CONFIGURATION
// ============================================

const PORT = process.env.PORT || 3000;

const HUBSPOT_TOKEN = process.env.HUBSPOT_ACCESS_TOKEN;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;

const HUBSPOT_API = "https://api.hubapi.com";

const MAX_RETRIES = 5;
const MAX_QUEUE_SIZE = 10000;
const REQUEST_TIMEOUT = 30000;
const BETWEEN_JOBS_DELAY = 500;

const RETRY_BASE_DELAY = 3000;

if (!HUBSPOT_TOKEN) {
    throw new Error("HUBSPOT_ACCESS_TOKEN is missing");
}

// ============================================
// IN-MEMORY QUEUE
// ============================================

const queue = [];

const jobHistory = new Map();
const idempotencyKeys = new Map();

let isProcessing = false;
let activeJob = null;

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

// ============================================
// INDIA DATE
// ============================================

function getIndiaDate() {
    return new Intl.DateTimeFormat("en-CA", {
        timeZone: "Asia/Kolkata",
        year: "numeric",
        month: "2-digit",
        day: "2-digit"
    }).format(new Date());
}

function getHubSpotDateTimestamp() {
    const date = getIndiaDate();

    return String(
        Date.parse(`${date}T00:00:00Z`)
    );
}

// ============================================
// MOBILE NORMALIZATION
// ============================================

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

// ============================================
// NAME SPLIT
// ============================================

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

// ============================================
// HUBSPOT API REQUEST
// ============================================

async function hubspotRequest(
    endpoint,
    method = "GET",
    body = null
) {
    const response = await fetch(
        `${HUBSPOT_API}${endpoint}`,
        {
            method,
            headers: {
                Authorization: `Bearer ${HUBSPOT_TOKEN}`,
                "Content-Type": "application/json"
            },
            body: body ? JSON.stringify(body) : undefined,
            signal: AbortSignal.timeout(REQUEST_TIMEOUT)
        }
    );

    const responseText = await response.text();

    let result = {};

    try {
        result = responseText
            ? JSON.parse(responseText)
            : {};
    } catch {
        result = { message: responseText };
    }

    if (!response.ok) {
        const error = new Error(
            result.message ||
            `HubSpot API Error: ${response.status}`
        );

        error.status = response.status;
        error.body = result;

        throw error;
    }

    return result;
}

// ============================================
// HUBSPOT CONTACT SEARCH
// MAX 4 FILTER GROUPS PER REQUEST
// ============================================

async function searchContactByProperty(property, mobile) {

    const variants = [
        mobile,
        `+91${mobile}`,
        `91${mobile}`,
        `0${mobile}`
    ];

    const filterGroups = variants.map(value => ({
        filters: [
            {
                propertyName: property,
                operator: "EQ",
                value
            }
        ]
    }));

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
        }
    );

    return result.results || [];
}

// ============================================
// FIND CONTACT BY MOBILE
// ============================================

async function findContact(mobile) {

    const digits = normalizeMobile(mobile);

    if (digits.length !== 10) {
        throw new Error("Invalid Indian mobile number");
    }

    // Search phone property
    const phoneResults = await searchContactByProperty(
        "phone",
        digits
    );

    let contact = phoneResults.find(item => {
        return (
            normalizeMobile(item.properties.phone) === digits
        );
    });

    if (contact) {
        console.log("Contact found using phone:", contact.id);
        return contact;
    }

    // Search mobilephone property
    const mobileResults = await searchContactByProperty(
        "mobilephone",
        digits
    );

    contact = mobileResults.find(item => {
        return (
            normalizeMobile(item.properties.mobilephone) === digits
        );
    });

    if (contact) {
        console.log(
            "Contact found using mobilephone:",
            contact.id
        );
    }

    return contact || null;
}

// ============================================
// CREATE NEW CONTACT
// ============================================

async function createContact(data) {

    const name = splitName(data.name);

    const result = await hubspotRequest(
        "/crm/v3/objects/contacts",
        "POST",
        {
            properties: {
                firstname: name.firstname,
                lastname: name.lastname,

                phone: `+91${data.mobile}`,

                date_whatsapp: getHubSpotDateTimestamp(),

                custom_offline_sources_trail: "Purchased Data"
            }
        }
    );

    return result;
}

// ============================================
// UPDATE EXISTING CONTACT
// ONLY DATE_WHATSAPP
// ============================================

async function updateContactDate(contactId) {

    return await hubspotRequest(
        `/crm/v3/objects/contacts/${contactId}`,
        "PATCH",
        {
            properties: {
                date_whatsapp: getHubSpotDateTimestamp()
            }
        }
    );
}

// ============================================
// CREATE HUBSPOT NOTE
// ============================================

async function createHubSpotNote(contactId, data) {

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
            }
        }
    );

    return note;
}

// ============================================
// ASSOCIATE NOTE WITH CONTACT
// ============================================

async function associateNote(noteId, contactId) {

    return await hubspotRequest(
        `/crm/v4/objects/notes/${noteId}/associations/contacts/${contactId}/202`,
        "PUT"
    );
}

// ============================================
// PROCESS ONE JOB
// ============================================

async function processContact(job) {

    const data = job.data;

    // Step 1: Find contact only if not already identified
    if (!job.context.contactId) {

        const existingContact = await findContact(
            data.mobile
        );

        if (existingContact) {

            job.context.contactId = existingContact.id;
            job.context.action = "updated";

        } else {

            const newContact = await createContact(data);

            job.context.contactId = newContact.id;
            job.context.action = "created";

        }

    }

    const contactId = job.context.contactId;

    // Step 2: Update existing contact date
    // New contacts already receive the date at creation.
    if (
        job.context.action === "updated" &&
        !job.context.dateUpdated
    ) {

        await updateContactDate(contactId);

        job.context.dateUpdated = true;

    }

    // Step 3: Create note only if not already created
    if (!job.context.noteId) {

        const note = await createHubSpotNote(
            contactId,
            data
        );

        job.context.noteId = note.id;

    }

    // Step 4: Associate note only if not already associated
    if (!job.context.noteAssociated) {

        await associateNote(
            job.context.noteId,
            contactId
        );

        job.context.noteAssociated = true;

    }

    return {
        status: "success",
        action: job.context.action,
        contactId,
        noteId: job.context.noteId,
        date: getIndiaDate()
    };
}

// ============================================
// RETRY LOGIC
// ============================================

function isRetryable(error) {

    const status = error.status;

    // Retry network errors, rate limits and server errors
    if (!status) return true;

    return (
        status === 429 ||
        status === 408 ||
        status >= 500
    );
}

async function processWithRetry(job) {

    for (
        let attempt = 1;
        attempt <= MAX_RETRIES;
        attempt++
    ) {

        try {

            console.log(
                `Job ${job.id}: Attempt ${attempt}/${MAX_RETRIES}`
            );

            const result = await processContact(job);

            return result;

        } catch (error) {

            console.error(
                `Job ${job.id} failed:`,
                error.message
            );

            if (
                attempt === MAX_RETRIES ||
                !isRetryable(error)
            ) {
                throw error;
            }

            const delay =
                error.status === 429
                    ? 15000
                    : RETRY_BASE_DELAY * attempt;

            console.log(
                `Retrying job ${job.id} after ${delay}ms`
            );

            await sleep(delay);
        }
    }
}

// ============================================
// JOB HISTORY MANAGEMENT
// ============================================

function saveJobHistory(job) {

    jobHistory.set(job.id, {
        id: job.id,
        status: job.status,
        data: job.data,
        result: job.result || null,
        error: job.error || null,
        attempts: job.attempts || 0,
        createdAt: job.createdAt,
        completedAt: job.completedAt || null
    });

    // Limit history memory usage
    while (jobHistory.size > 5000) {

        const oldestKey = jobHistory.keys().next().value;

        jobHistory.delete(oldestKey);

    }
}

// ============================================
// QUEUE PROCESSOR
// ============================================

async function processQueue() {

    if (isProcessing) return;

    isProcessing = true;

    try {

        while (queue.length > 0) {

            const job = queue.shift();

            activeJob = job;

            job.status = "processing";
            job.startedAt = new Date().toISOString();

            try {

                const result = await processWithRetry(job);

                job.status = "completed";
                job.result = result;

                console.log(
                    `Job completed: ${job.id}`,
                    result
                );

            } catch (error) {

                job.status = "failed";
                job.error = error.message;

                console.error(
                    `Job permanently failed: ${job.id}`,
                    error.message
                );

            }

            job.completedAt = new Date().toISOString();

            saveJobHistory(job);

            activeJob = null;

            await sleep(BETWEEN_JOBS_DELAY);

        }

    } finally {

        isProcessing = false;
        activeJob = null;

        if (queue.length > 0) {
            setImmediate(processQueue);
        }

    }
}

// ============================================
// ADD JOB
// ============================================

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

    setImmediate(processQueue);

    return job;
}

// ============================================
// WEBHOOK AUTHENTICATION
// ============================================

function authenticateWebhook(req) {

    if (!WEBHOOK_SECRET) {
        return true;
    }

    const supplied = String(
        req.headers["x-webhook-secret"] || ""
    );

    const expectedBuffer = Buffer.from(WEBHOOK_SECRET);
    const suppliedBuffer = Buffer.from(supplied);

    if (
        expectedBuffer.length !== suppliedBuffer.length
    ) {
        return false;
    }

    return crypto.timingSafeEqual(
        expectedBuffer,
        suppliedBuffer
    );
}

// ============================================
// RECEIVE WEBHOOK
// ============================================

app.post("/webhook", (req, res) => {

    try {

        if (!authenticateWebhook(req)) {

            return res.status(401).json({
                status: "error",
                message: "Unauthorized"
            });

        }

        const body = req.body || {};

        const mobile = normalizeMobile(body.mobile);

        if (mobile.length !== 10) {

            return res.status(400).json({
                status: "error",
                message: "Valid 10-digit mobile required"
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

        const requestId = String(
            body.requestId ||
            req.headers["idempotency-key"] ||
            ""
        ).trim();

        // Prevent duplicate event when same request ID is supplied
        if (requestId && idempotencyKeys.has(requestId)) {

            return res.status(202).json({
                status: "duplicate",
                jobId: idempotencyKeys.get(requestId),
                message: "Request already queued or processed"
            });

        }

        const job = addToQueue(data, requestId);

        if (requestId) {
            idempotencyKeys.set(requestId, job.id);
        }

        return res.status(202).json({

            status: "queued",

            jobId: job.id,

            position: queue.length + (
                activeJob ? 1 : 0
            ),

            message: "Contact added to processing queue"

        });

    } catch (error) {

        console.error(
            "Webhook error:",
            error.message
        );

        return res.status(500).json({
            status: "error",
            message: error.message
        });

    }

});

// ============================================
// HEALTH CHECK
// ============================================

app.get("/", (req, res) => {

    res.json({

        status: "running",

        service: "Spandan HubSpot Automation",

        queue: "enabled",

        processing: isProcessing

    });

});

// ============================================
// QUEUE STATUS
// ============================================

app.get("/queue-status", (req, res) => {

    const completed = [...jobHistory.values()]
        .filter(job => job.status === "completed").length;

    const failed = [...jobHistory.values()]
        .filter(job => job.status === "failed").length;

    res.json({

        status: "success",

        queue: {

            waiting: queue.length,

            active: activeJob ? 1 : 0,

            completed,

            failed

        },

        currentJob: activeJob
            ? activeJob.id
            : null,

        processing: isProcessing

    });

});

// ============================================
// JOB DETAILS
// ============================================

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

// ============================================
// MANUAL RETRY FAILED JOB
// ============================================

app.post("/retry/:id", (req, res) => {

    const job = jobHistory.get(req.params.id);

    if (!job || job.status !== "failed") {

        return res.status(404).json({

            status: "error",

            message: "Failed job not found"

        });

    }

    try {

        const newJob = {

            id: crypto.randomUUID(),

            data: job.data,

            context: {
                ...(job.context || {})
            },

            status: "waiting",

            attempts: 0,

            createdAt: new Date().toISOString()

        };

        if (queue.length >= MAX_QUEUE_SIZE) {
            return res.status(503).json({
                status: "error",
                message: "Queue is full"
            });
        }

        queue.push(newJob);

        saveJobHistory(newJob);

        setImmediate(processQueue);

        return res.status(202).json({

            status: "queued",

            jobId: newJob.id,

            message: "Failed job added to queue again"

        });

    } catch (error) {

        return res.status(500).json({
            status: "error",
            message: error.message
        });

    }

});

// ============================================
// SERVER START
// ============================================

app.listen(PORT, () => {

    console.log(
        `Spandan HubSpot server running on port ${PORT}`
    );

    console.log(
        "Sequential queue processing enabled"
    );

});
