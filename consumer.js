const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'my-consumer',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'car-consumer-group' });

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const runConsumer = async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: 'car-topic', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      await delay(2000)
      console.log('done')
      console.log({
        partition,
        offset: message.offset,
        key: message.key.toString(),
        value: message.value.toString()
      });
      // Process the message
    }
  });
};

runConsumer().catch(console.error);