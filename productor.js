
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
    clientId: 'tienda-compras',
    brokers: ['localhost:9092']
});

const producer = kafka.producer();

async function enviarCompras() {
    await producer.connect();
    console.log('PRODUCTOR NODE.JS CONECTADO A KAFKA');

    const compras = [
        'Compra 7: Cliente 107 compro una camara',
        'Compra 8: Cliente 108 compro una impresora',
        'Compra 9: Cliente 109 compro una consola'
    ];

    for (const compra of compras) {
        await producer.send({
            topic: 'compras',
            messages: [{ value: compra }]
        });

        console.log('Mensaje enviado:', compra);
    }

    await producer.disconnect();
    console.log('Todos los mensajes fueron enviados correctamente.');
}

enviarCompras().catch(console.error);
