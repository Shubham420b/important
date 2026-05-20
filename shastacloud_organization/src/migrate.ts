import { AppContext } from "./context";
AppContext.loadContext()

import {OrganizationApp} from './application';
import {Util, ErrorCode, ErrorMessage, KAFKA, CONSTANT, PERMISSION} from './global';

export async function migrate(args: string[]) {

    global.CONSTANT = CONSTANT
    global.ErrorCode = ErrorCode
    global.ErrorMessage = ErrorMessage
    global.KAFKA = KAFKA
    global.Util = Util
    global.PERMISSION = PERMISSION
  const existingSchema = args.includes('--rebuild') ? 'drop' : 'alter';
  console.log('Migrating schemas (%s existing schema)', existingSchema);

  const app = new OrganizationApp();
  await app.boot();
  await app.migrateSchema({
    existingSchema,
   // models:['OrgTypeRole']
   //models:['OrganizationType','Role','Organization','Identity','Unsubscribe']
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
