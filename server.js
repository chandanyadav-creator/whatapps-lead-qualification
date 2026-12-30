
require("dotenv").config();

const express = require("express");
const { Queue, Worker } = require("bullmq");
const Redis = require("ioredis");

const app = express();
app.use(express.json({ limit: "1mb" }));

const PORT = process.env.PORT || 3000;
const HUBSPOT_TOKEN = process.env.HUBSPOT_ACCESS_TOKEN;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;
const HUBSPOT_API = "https://api.hubapi.com";

// Redis connection
const redis = new Redis(process.env.REDIS_URL, {
    maxRetriesPerRequest: null,
    enableReadyCheck: true
});

const queueName = "spandan-hubspot-contacts";

// Persistent FIFO queue
const contactQueue = new Queue(queueName, {
    connection: redis
});

// India date
function getIndiaDate() {
    return new Intl.DateTimeFormat("en-CA", {
        timeZone: "Asia/Kolkata",
        year: "numeric",
        month: "2-digit",
        day: "2-digit"
    }).format(new Date());
}

// Normalize Indian mobile number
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

// HubSpot API helper
async function hubspotRequest(endpoint, method, body) {
    const response = await fetch(
        `${HUBSPOT_API}${endpoint}`,
        {
            method,
            headers: {
                Authorization: `Bearer ${HUBSPOT_TOKEN}`,
                "Content-Type": "application/json"
            },
            body: body ? JSON.stringify(body) : undefined
        }
    );

    const result = await response.json();

    if (!response.ok) {
        throw new Error(
            `HubSpot ${response.status}: ${JSON.stringify(result)}`
        );
    }

    return result;
}

// Split full name
function splitName(name) {
    const parts = String(name || "").trim().split(/\s+/);

    return {
        firstname: parts[0] || "",
        lastname: parts.slice(1).join(" ")
    };
}

// Search contact using phone and mobilephone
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
                filters: [{
                    propertyName: property,
                    operator: "EQ",
                    value
                }]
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
        return (
            normalizeMobile(contact.properties.phone) === mobile ||
            normalizeMobile(contact.properties.mobilephone) === mobile
        );
    }) || null;
}

// Create contact note and associate it
async function createContactNote(contactId, data) {

    const noteLines = [
        "WhatsApp Button Click Details",
        "",
        `Button Clicked: ${data.template || "Not provided"}`,
        `Day: ${data.day || "Not provided"}`,
        `Time: ${data.time || "Not provided"}`
    ];

    const noteBody = noteLines.join("\n");

    // Create note in HubSpot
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

    console.log(
        `Note created and associated with contact ${contactId}`
    );

    return note.id;
}

// Main job processor
async function processContact(data) {

    const mobile = normalizeMobile(data.mobile);

    if (mobile.length !== 10) {
        throw new Error("Invalid mobile number");
    }

    const currentDate = getIndiaDate();

    // HubSpot date-only property timestamp (UTC midnight)
    const dateTimestamp = String(
        Date.parse(`${currentDate}T00:00:00Z`)
    );

    // Search contact
    let contact = await findContact(mobile);
    let action;

    if (contact) {

        // Existing contact: ONLY update WhatsApp date
        await hubspotRequest(
            `/crm/v3/objects/contacts/${contact.id}`,
            "PATCH",
            {
                properties: {
                    date_whatsapp: dateTimestamp
                }
            }
        );

        action = "updated";

        console.log(`Existing contact updated: ${contact.id}`);

    } else {

        // New contact creation
        const name = splitName(data.name);

        contact = await hubspotRequest(
            "/crm/v3/objects/contacts",
            "POST",
            {
                properties: {
                    firstname: name.firstname,
                    lastname: name.lastname,
                    phone: `+91${mobile}`,
                    date_whatsapp: dateTimestamp,
                    custom_offline_sources_trail: "Purchased Data"
                }
            }
        );

        action = "created";

        console.log(`New contact created: ${contact.id}`);
    }

    // Create note for BOTH existing and new contacts
    const noteId = await createContactNote(contact.id, data);

    return {
        status: "success",
        action,
        contactId: contact.id,
        noteId,
        date: currentDate
    };
}

// Worker: Only ONE job at a time
const worker = new Worker(
    queueName,
    async job => {

        console.log("Processing job:", job.id);

        const result = await processContact(job.data);

        console.log("Completed job:", job.id, result);

        return result;
    },
    {
        connection: redis,
        concurrency: 1,

        // Rate limit HubSpot requests at job level
        limiter: {
            max: 100,
            duration: 60000
        }
    }
);

// Worker events
worker.on("completed", job => {
    console.log(`Job completed: ${job.id}`);
});

worker.on("failed", (job, error) => {
    console.error(
        `Job failed: ${job?.id}`,
        error.message
    );
});

// Webhook endpoint
app.post("/webhook", async (req, res) => {

    try {

        if (
            WEBHOOK_SECRET &&
            req.headers["x-webhook-secret"] !== WEBHOOK_SECRET
        ) {
            return res.status(401).json({
                status: "error",
                message: "Unauthorized"
            });
        }

        const data = req.body;

        const mobile = normalizeMobile(data.mobile);

        if (mobile.length !== 10) {
            return res.status(400).json({
                status: "error",
                message: "Valid 10-digit mobile required"
            });
        }

        // Add job to persistent queue
        const job = await contactQueue.add(
            "process-hubspot-contact",
            {
                name: String(data.name || ""),
                mobile,
                day: String(data.day || ""),
                time: String(data.time || ""),
                template: String(
                    data.template || "Unknown Button"
                )
            },
            {
                attempts: 5,

                backoff: {
                    type: "exponential",
                    delay: 5000
                },

                removeOnComplete: {
                    age: 86400,
                    count: 5000
                },

                removeOnFail: false
            }
        );

        console.log("Job added to queue:", job.id);

        // Return immediately; worker processes in background
        return res.status(202).json({
            status: "queued",
            jobId: job.id,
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

// Queue status endpoint
app.get("/queue-status", async (req, res) => {

    try {

        const counts = await contactQueue.getJobCounts(
            "waiting",
            "active",
            "completed",
            "failed",
            "delayed"
        );

        res.json({
            status: "success",
            queue: counts,
            processing: counts.active,
            pending: counts.waiting
        });

    } catch (error) {

        res.status(500).json({
            status: "error",
            message: error.message
        });
    }
});

// Start server
app.listen(PORT, () => {
    console.log(
        `Spandan HubSpot Queue Server running on ${PORT}`
    );
});
