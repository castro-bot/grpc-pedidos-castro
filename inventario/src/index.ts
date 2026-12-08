import express,{Request, Response} from "express";
import { iniciarGrpc, caos } from "./grpc";

const PORT= Number(process.env.PORT??3001);

const RETARDO_MS=Number(process.env.RETARDO_MS??1000);
const stock= new Map<string,number>([
["Laptop-14",5],
["MOUSE-USB",40],
["TECLADO-ES",12],
["MONITOR-24",0],
["CASTRO-USB",25]

]);
const esperar = (ms:number)=> new Promise <void>((r)=> setTimeout(r,ms));
const app= express();

app.get("/health",(_req: Request, res: Response) =>{

    res.json({status:"ok",servicio: "inventario"});
});

app.post("/caos", (req: Request, res: Response) => {
    caos.lentas = Number(req.query.lentas ?? 1);
    res.json({ lentas: caos.lentas });
});


app.get("/stock/:sku", async (req: Request<{sku: string}>,res: Response) =>{

    if(RETARDO_MS>0) await esperar ( RETARDO_MS);

    const disponible= stock.get(req.params.sku);

    if(disponible===undefined){
        res.status(404).json({error: "sku no encontrado "+req.params.sku});
        return;
    }
    res.json({sku: req.params.sku, disponible});

    });


app.listen(PORT,()=>{

    console.log("servicios de inventario escuchando en el puerto: "+PORT+ " retraso: "+RETARDO_MS+"ms");
});

iniciarGrpc(stock, RETARDO_MS);
