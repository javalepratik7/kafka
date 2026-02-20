const { kafka } = require('./client')

async function init() {
    const producer = kafka.producer()

    console.log("connecting producer ")

    await producer.connect()

    console.log("producer connected successfully")

    await producer.send({
        topic: 'rider-updates',
        messages: [
            { key: 'key1', value: 'hello world', partition: 0 },
            { key: 'key2', value: 'hey hey!', partition: 1 }
        ],
    })

    producer.disconnect()

}

init()