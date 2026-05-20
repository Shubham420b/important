import { AppContext } from "./context";
AppContext.loadContext();
import { ShastaNetworkApplication } from "./application";
import {FaultHandler} from './services/faulthandling.service';
import {CONSTANT, ErrorCode, ErrorMessage, KAFKA, PERMISSION, Util} from './global';


export async function migrate(args: string[]) {
  const existingSchema = args.includes("--rebuild") ? "drop" : "alter";

  global.PERMISSION = PERMISSION
  global.Util = Util
  global.ErrorCode = ErrorCode
  global.ErrorMessage = ErrorMessage
  global.KAFKA = KAFKA
  global.faultHandler = new FaultHandler()
  global.CONSTANT = CONSTANT
  const app = new ShastaNetworkApplication();
  await app.boot();
  await app.migrateSchema({
    existingSchema,
    models: ["PasswordType","InfraPassword"],
  });

  // Connectors usually keep a pool of opened connections,
  // this keeps the process running even after all work is done.
  // We need to exit explicitly.
  process.exit(0);
}

migrate(process.argv).catch((err) => {
  console.error("Cannot migrate database schema", err);
  process.exit(1);
});
