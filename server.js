
require("dotenv").config();

const express = require("express");
const crypto = require("crypto");

const app = express();

app.use(express.json({ limit: "1mb" }));

// ==========================================
// CONFIGURATION
// ==========================================

const PORT = process.env.PORT || 3000;

const HUBSPOT_TOKEN = process.env.HUBSPOT_ACCESS_TOKEN;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;

const HUBSPOT_API = "https://api.hubapi.com";

const MAX_RETRIES = 5;
const RETRY_DELAY = 3000;
const MAX_QUEUE_SIZE = 10000;

// One job at a time
const queue = [];

let isProcessing = false;
let activeJob = null;

const jobHistory = new Map();
const processedRequests = new Map();

// ==========================================
// INDIA DATE
// ==========================================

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

// ==========================================
// MOBILE NORMALIZATION
// ==========================================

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

// ==========================================
// NAME SPLIT
// ==========================================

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

// ==========================================
// DELAY HELPER
// ==========================================

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

// ==========================================
// HUBSPOT API REQUEST
// ==========================================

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
            signal: AbortSignal.timeout(30000)
        }
    );

    const text = await response.text();

    let result = {};

    try {
        result = text ? JSON.parse(text) : {};
    } catch {
        result = { message: text };
    }

    if (!response.ok) {
        const error = new Error(
            result.message ||
            `HubSpot API returned ${response.status}`
        );

        error.status = response.status;
        error.body = result;

        throw error;
    }

    return result;
}

// ==========================================
// FIND CONTACT
// ==========================================

async function findContact(mobile) {

    const variants = [
        mobile,
        `+91${mobile}`,
        `91${mobile}`,
        `0${mobile}`
    ];

    const filterGroups = [];

    for (const property of ["phone", "mobilephone"]) {

        for (const value of variants) {

            filterGroups.push({
                filters: [
                    {
                        propertyName: property,
                        operator: "EQ",
                        value
                    }
                ]
            });

        }
    }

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

    return result.results.find(contact => {

        const phone = normalizeMobile(
            contact.properties.phone
        );

        const mobilephone = normalizeMobile(
            contact.properties.mobilephone
        );

        return phone === mobile || mobilephone === mobile;

    }) || null;
}

// ==========================================
// CREATE CONTACT
// ==========================================

async function createContact(data) {

    const name = splitName(data.name);

    return await hubspotRequest(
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
}

// ==========================================
// UPDATE EXISTING CONTACT
// ONLY DATE_WHATSAPP
// ==========================================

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

// ==========================================
// CREATE HUBSPOT NOTE
// ==========================================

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

    // Create note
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

    // Associate note with contact
    await hubspotRequest(
        `/crm/v4/objects/notes/${note.id}/associations/contacts/${contactId}/202`,
        "PUT"
    );

    return note.id;
}

// ==========================================
// PROCESS CONTACT
// ==========================================

async function processContact(data) {

    console.log(
        `Processing mobile: ${data.mobile}`
    );

    // Search existing contact
    let contact = await findContact(data.mobile);

    let action;

    if (contact) {

        // Existing contact
        await updateContactDate(contact.id);

        action = "updated";

        console.log(
            `Existing contact updated: ${contact.id}`
        );

    } else {

        // New contact
        contact = await createContact(data);

        action = "created";

        console.log(
            `New contact created: ${contact.id}`
        );

    }

    // Create note for both existing and new contacts
    const noteId = await createHubSpotNote(
        contact.id,
        data
    );

    return {
        status: "success",
        action,
        contactId: contact.id,
        noteId,
        date: getIndiaDate()
    };
}

// ==========================================
// RETRY PROCESS
// ==========================================

async function processWithRetry(job) {

    for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {

        try {

            console.log(
                `Job ${job.id}: Attempt ${attempt}/${MAX_RETRIES}`
            );

            return await processContact(job.data);

        } catch (error) {

            console.error(
                `Job ${job.id} failed:`,
                error.message
            );

            if (attempt === MAX_RETRIES) {
                throw error;
            }

            // Longer wait for rate limits and server errors
            const retryDelay =
                error.status === 429
                    ? 15000
                    : RETRY_DELAY * attempt;

            await sleep(retryDelay);
        }
    }
}

// ==========================================
// QUEUE PROCESSOR
// ONE JOB AT A TIME
// ==========================================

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
                    `Job completed: ${job.id}`
                );

            } catch (error) {

                job.status = "failed";
                job.error = error.message;

                console.error(
                    `Job permanently failed: ${job.id}`
                );

            }

            job.completedAt = new Date().toISOString();

            jobHistory.set(job.id, {
                id: job.id,
                status: job.status,
                result: job.result || null,
                error: job.error || null,
                completedAt: job.completedAt
            });

            activeJob = null;

            // Small gap between contacts
            await sleep(500);
        }

    } finally {

        isProcessing = false;
        activeJob = null;

        // Handle a job added near processor shutdown
        if (queue.length > 0) {
            setImmediate(processQueue);
        }

    }
}

// ==========================================
// ADD JOB TO QUEUE
// ==========================================

function addToQueue(data) {

    if (queue.length >= MAX_QUEUE_SIZE) {
        throw new Error("Queue is full");
    }

    const job = {
        id: crypto.randomUUID(),
        data,
        status: "waiting",
        createdAt: new Date().toISOString()
    };

    jobHistory.set(job.id, job);

    queue.push(job);

    // Start processing
    setImmediate(processQueue);

    return job;
}

// ==========================================
// WEBHOOK ENDPOINT
// ==========================================

app.post("/webhook", (req, res) => {

    try {

        // Authentication
        if (
            WEBHOOK_SECRET &&
            req.headers["x-webhook-secret"] !== WEBHOOK_SECRET
        ) {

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
                message: "Valid 10-digit Indian mobile required"
            });

        }

        const data = {
            name: String(body.name || "").trim(),
            mobile,
            day: String(body.day || "").trim(),
            time: String(body.time || "").trim(),
            template: String(body.template || "").trim()
                || "Unknown Button"
        };

        // Optional idempotency key
        const requestId = String(
            body.requestId ||
            req.headers["idempotency-key"] ||
            ""
        ).trim();

        if (requestId && processedRequests.has(requestId)) {

            return res.status(202).json({
                status: "duplicate",
                jobId: processedRequests.get(requestId),
                message: "Request already received"
            });

        }

        // Add to queue
        const job = addToQueue(data);

        if (requestId) {
            processedRequests.set(requestId, job.id);
        }

        return res.status(202).json({
            status: "queued",
            jobId: job.id,
            position: queue.length + (activeJob ? 1 : 0),
            message: "Contact added to processing queue"
        });

    } catch (error) {

        console.error("Webhook error:", error.message);

        return res.status(500).json({
            status: "error",
            message: error.message
        });

    }
});

// ==========================================
// HEALTH CHECK
// ==========================================

app.get("/", (req, res) => {

    res.json({
        status: "running",
        service: "Spandan HubSpot Automation",
        queue: "active"
    });

});

// ==========================================
// QUEUE STATUS
// ==========================================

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

// ==========================================
// JOB DETAILS
// ==========================================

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

// ==========================================
// START SERVER
// ==========================================

if (!HUBSPOT_TOKEN) {
    throw new Error("HUBSPOT_ACCESS_TOKEN is missing");
}

app.listen(PORT, () => {

    console.log(
        `Spandan HubSpot server running on port ${PORT}`
    );

    console.log(
        "Sequential queue processing enabled"
    );

});
