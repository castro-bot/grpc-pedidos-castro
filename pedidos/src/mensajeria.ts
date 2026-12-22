import amqp, {ConfirmChannel} from 'amqplib'

const RABBITMQ_URL = process.env.RABBITMQ_URL?? 'amqp://localhost';
export const EXCHANGE = 'pedidos';

let canal: ConfirmChannel | undefined;

export async function conectar() {
    const conexion = await amqp.connect(RABBITMQ_URL);
    conexion.on("error", (e)=> console.error("rabbit error de conexion: "+ e.message));
    conexion.on("close", ()=> {console.error("rabbit conexion cerrada")
        canal = undefined;});
    const nuevo = await conexion.createConfirmChannel();
    nuevo.on("error", (e)=> console.error("rabbit error de canal: " + e.message));
    await nuevo.assertExchange(EXCHANGE, "topic", {durable: true});
    await nuevo.assertQueue("reportes.solicitudes", {durable: true});
    await nuevo.bindQueue("reportes.solicitudes", EXCHANGE, "reporte.solicitado");
    nuevo.on("close", () => { canal = undefined; });
    canal = nuevo;
    console.log("rabbit conectado al exchange " + EXCHANGE);
}

export async function publicar(clave: string, evento: object): Promise<boolean> {
    const activo = canal;
    if (!activo) return false;
    const cuerpo = Buffer.from(JSON.stringify(evento));
    try {
        await new Promise<void>((resolve, reject) => {
            activo.publish(EXCHANGE, clave, cuerpo, {
                persistent: true,
                contentType: "application/json"
            }, (error) => error ? reject(error) : resolve());
        });
        return true;
    } catch (error) {
        console.error("rabbit fallo al publicar " + clave, error);
        return false;
    }
}
