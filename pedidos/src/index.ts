import express, {Request, Response} from "express";
import {randomUUID} from "node:crypto";
import {contarPrimos} from "./calculo";
import {Worker} from "node:worker_threads";
import path from "node:path"
import { aHttp, llamarConReintento } from "./inventario-grpc";
import { conectar, publicar } from "./mensajeria";

const PORT= Number(process.env.PORT?? 3000);
const INVENTARIO_GRPC = process.env.INVENTARIO_GRPC ?? "localhost:50051";
const TIMEOUT_MS = Number(process.env.TIMEOUT_MS ?? 2000);
const REPORTE_N =Number(process.env.REPORTE_N?? 8_000_000)

interface Pedido {
    id: string;
    sku: string;
    cantidad: number;
    creadoEn: string;
    clave: string;
}

const pedidos: Pedido []=[];
const pedidosPorClave = new Map<string, Pedido>();
const enProceso = new Set<string>();
const app= express();
app.use(express.json());

app.get ("/health",(_req: Request, res: Response) =>{

    res.json({status:"ok",servicio: "pedidos"});
});

app.get("/pedidos",(_req: Request, res: Response) =>{

    res.json(pedidos);

});

app.post("/pedidos",async(req: Request, res: Response )=>{
const {sku, cantidad}= req.body??{};
if (typeof sku !== "string" || typeof cantidad !== "number" || cantidad <=0){
     res.status(400).json ({error: " tipos de datos incorrectos o cantidad negativa"});
     return;

}
const clave = req.get("Idempotency-Key")?.trim() || randomUUID();
const previo = pedidosPorClave.get(clave);
if (previo) {
    if (previo.sku !== sku || previo.cantidad !== cantidad) {
        console.warn(`[pedidos] conflicto local clave=${clave}: 422`);
        res.status(422).json({ error: "IDEMPOTENCY_CONFLICT", motivo: "clave usada con otros datos" });
        return;
    }
    console.log(`[pedidos] replay clave=${clave} pedido=${previo.id}: 201`);
    res.set("Idempotent-Replayed", "true").status(201).json(previo);
    return;
}
if (enProceso.has(clave)) {
    console.warn(`[pedidos] en proceso clave=${clave}: 409`);
    res.status(409).json({ error: "IDEMPOTENCY_IN_PROGRESS", motivo: "hay un pedido procesandose con esta clave" });
    return;
}
enProceso.add(clave);
const inicio = performance.now();
console.log(`[pedidos] inicio clave=${clave} sku=${sku} cantidad=${cantidad}`);
try {
    await llamarConReintento("Reservar", { sku, cantidad, clave });
    const pedido: Pedido = { id: randomUUID(), sku, cantidad, clave, creadoEn: new Date().toISOString() };
    pedidos.push(pedido);

    const publicado = await publicar("pedido.creado", {tipo: "PedidoCreado", ... pedido});
    if (!publicado) console.error("pedido creado no publicado: " + pedido.id)

    pedidosPorClave.set(clave, pedido);
    console.log(`[pedidos] creado clave=${clave} pedido=${pedido.id}: 201`);
    res.status(201).json(pedido);
} catch (error) {
    const duracionMs = Math.round(performance.now() - inicio);
    const { status, cuerpo } = aHttp(error);
    console.error(`[pedidos] clave=${clave} ${cuerpo.error}: ${cuerpo.motivo}; HTTP ${status}`);
    res.status(status).json({ ...cuerpo, duracionMs });
} finally {

    enProceso.delete(clave);
}
});

    function leerN(req: Request):number{
        const n = Number(req.query.n ?? REPORTE_N);
        return Number.isInteger(n) && n>0 && n<=50_000_000 ? n : REPORTE_N;
    };

app.post("/reportes", async (req: Request, res: Response) => {
    const solicitud = {
        tipo: "ReporteSolicitado",
        id: randomUUID(),
        n: leerN(req),
        solicitadoEn: new Date().toISOString()
    };
    const publicado = await publicar("reporte.solicitado", solicitud);
    if (!publicado) {
        console.error("reporte no publicado: " + solicitud.id);
        res.status(503).json({error: "MENSAJERIA_NO_DISPONIBLE"});
        return;
    }
    res.status(202).json({...solicitud, estado: "en cola"});
});

app.get("/reporte/bloqueante",(req: Request, res: Response )=>{
    const n= leerN(req);
    const inicio= performance.now();
    const primos= contarPrimos(n);
    const duracionMs=Math.round(performance.now()-inicio);
    res.json({modo:"bloqueando",n, primos, duracionMs});
});

function contarPrimosenWorker(n:number): Promise<number>{

    return new Promise (( resolve,reject)=>{
            const archivo = path.join (__dirname, "worker-reporte.js");
            const w= new Worker(archivo, {workerData:{n}});
        w.once("message",(primos: number) => resolve(primos) );
        w.once("error",reject);

        });

};

app.get("/reporte/worker", async (req: Request, res: Response )=>{
 const n= leerN(req);
    const inicio= performance.now();
    const primos= await contarPrimosenWorker(n);
    const duracionMs=Math.round(performance.now()-inicio);
    res.json({modo:"worker",n, primos, duracionMs});

});

conectar().catch((e)=>
    console.error("rabbit no se puede conectar: "+ e.message));

app.listen(PORT,()=>{

console.log("servivio de pedidos escuchando en el puerto: "+PORT+ " inventario: "+INVENTARIO_GRPC+ " timeout: "+TIMEOUT_MS+"ms");

});

