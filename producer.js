const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'my-producer',
  brokers: ['localhost:9092']
});

const producer = kafka.producer({
  createPartitioner: () => {
    return ({ topic, partitionMetadata, message }) => {
      const key = message.key.toString();
      const numPartitions = partitionMetadata.length;
      console.log({ key })
      console.log({ topic })
      console.log({ numPartitions })

      // Hash the key (car-id) to ensure the same key goes to the same partition
      const partition = Math.abs(hashCode(key)) % numPartitions;
      console.log({ partition })
      console.log('\n')
      return partition;
    };
  }
});

// Simple hash function to calculate hash code
function hashCode(str) {
  let hash = 0, i, chr;
  if (str.length === 0) return hash;
  for (i = 0; i < str.length; i++) {
    chr = str.charCodeAt(i);
    hash = ((hash << 5) - hash) + chr;
    hash |= 0; // Convert to 32bit integer
  }
  console.log({
    str,
    hash,
  })
  return hash;
}

const runProducer = async () => {
  await producer.connect();
  await producer.send({
    topic: 'car-topic',
    messages: [
      { key: 'car-id-1', value: 'message for car-id-1' },
      { key: 'car-id-2', value: 'message for car-id-2' },
      { key: 'car-id-1', value: 'message for car-id-1 duplicate' },
      { key: 'car-id-2', value: 'message for car-id-2 duplicate' },
      { key: 'car-id-7', value: 'message for car-id-7' },
      { key: 'car-id-7', value: 'message for car-id-7 duplicate' }
      // Add more messages as needed
    ]
  });
  await producer.disconnect();
};

runProducer().catch(console.error);