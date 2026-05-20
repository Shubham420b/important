import * as dotenv from "dotenv";
dotenv.config();
import {ApplicationConfig} from '@loopback/core';
import {OrganizationApp} from './application';

/**
 * Export the OpenAPI spec from the application
 */
async function exportOpenApiSpec(): Promise<void> {

  const config: ApplicationConfig = {
    rest: {
      basePath:'/api/v1',
      port: +(process.env.PORT ?? 3000), 
    }

  };

/*
  const outFile = process.argv[2] ?? '';
  const app = new OrganizationApp(config);
  await app.boot();
  await app.exportOpenApiSpec(outFile);
  */
}

exportOpenApiSpec().catch(err => {
  console.error('Fail to export OpenAPI spec from the application.', err);
  process.exit(1);
});
