import amqp from 'amqplib';
import {contarPrimos} from "./calculo";

const RABBITMQ_URL = process.env.RABBITMQ_URL ?? 'amqp://localhost';
const EXCHANGE = "pedidos";
const COLA = "reportes.solicitudes";

async function iniciar() {
    const conexion = await amqp.connect(RABBITMQ_URL);
    conexion.on("error",(e)=>console.error("rabbit error de conexion: "+e.message));
    conexion.on("close",()=>{console.error("rabbit conexion cerrado");
        process.exit(1);
    });
    const canal =await conexion.createChannel();
    canal.on("error",(e)=> console.error("error del canal: "+e.message));
    await canal.assertExchange(EXCHANGE, "topic",{durable:true});
    await canal.assertQueue(COLA,{durable:true});
    await canal.bindQueue(COLA,EXCHANGE,"reporte.solicitado");
    await canal.prefetch(1);
    await canal.consume(COLA, (msg) => {
        if (!msg) return;
        const {id, n, solicitadoEn} = JSON.parse(msg.content.toString());
        const reporte = `pid: ${process.pid} id: ${id}`;
        console.log(`calcula ${reporte} n: ${n} reentregado: ${msg.fields.redelivered}`);
        const inicio = performance.now();
        const primos = contarPrimos(n);
        const calculoMs = Math.round(performance.now() - inicio);
        const esperaTotalMs = Date.now() - Date.parse(solicitadoEn);
        console.log(`listo ${reporte} primos: ${primos} calculoMs: ${calculoMs} esperaTotalMs: ${esperaTotalMs}`);
        canal.ack(msg);
    }, {noAck: false});
    console.log(`reportes pid: ${process.pid} escuchando en la cola ${COLA}`);
}

iniciar().catch((e)=> {
    console.error("reportes no se puede iniciar: "+e.message);
    process.exit(1);
});
