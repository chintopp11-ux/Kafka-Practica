
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
    clientId: 'tienda-consumidor',
    brokers: ['localhost:9092']
});

const consumer = kafka.consumer({
    groupId: 'grupo-compras-node'
});

async function recibirCompras() {
    await consumer.connect();

    console.log('CONSUMIDOR NODE.JS CONECTADO A KAFKA');

    await consumer.subscribe({
        topic: 'compras',
        fromBeginning: true
    });

    console.log('Esperando mensajes...\n');

    await consumer.run({
        eachMessage: async ({ message }) => {
            console.log(
                'Mensaje recibido:',
                message.value.toString()
            );
        }
    });
}

recibirCompras().catch(console.error);
