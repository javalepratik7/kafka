const {kafka} = require('./client')

async function init() {
    const admin = kafka.admin()
    console.log("admin connecting ....")
    await admin.connect()

    console.log("Topic creating ")
    await admin.createTopics({
        topics: [
            {
                topic: "rider-updates",
                numPartitions: 2
            }
        ]
    })

    console.log("Topic created successfully")
    await admin.disconnect()
}

init()