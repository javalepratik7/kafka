const { kafka } = require('./client')

async function init() {
    const consumer = kafka.consumer({ groupId: "rider-group" })

    await consumer.connect()

    await consumer.subscribe({
        topic: "rider-updates",
        fromBeginning: true
    })

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            console.log("Topic:", topic)
            console.log("Partition:", partition)
            console.log("Message:", message.value.toString())
        }
    })
}

init()