import { AppContext } from "./context";
AppContext.loadContext()

import {TelemetryApp} from './application';
import {Util, ErrorCode, ErrorMessage, KAFKA, CONSTANT, PERMISSION} from './global';

export async function migrate(args: string[]) {

    global.CONSTANT = CONSTANT
    global.ErrorCode = ErrorCode
    global.PERMISSION = PERMISSION
    global.ErrorMessage = ErrorMessage
    global.KAFKA = KAFKA
    global.Util = Util
  const existingSchema = args.includes('--rebuild') ? 'drop' : 'alter';
  console.log('Migrating schemas (%s existing schema)', existingSchema);

  const app = new TelemetryApp();
  await app.boot();
  await app.migrateSchema({
    existingSchema,
   models: ['Organization','Venue','Infrastructure','Webhook']
});

  // Connectors usually keep a pool of opened connections,
  // this keeps the process running even after all work is done.
  // We need to exit explicitly.
  process.exit(0);
}
migrate(process.argv).catch(err => {
  console.error('Cannot migrate database schema', err);
  process.exit(1);
});