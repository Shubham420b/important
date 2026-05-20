/**
 * Must be first — loads env vars and validates required config before anything else loads.
 */
import {AppContext} from './context';
AppContext.loadContext();

import {ApplicationConfig} from '@loopback/core';
import {OpenApiSpec} from '@loopback/rest';
import * as fs from 'fs';
import {stringify as yamlStringify} from 'yaml';
import {ShastacloudInfrastructureApplication} from './application';
import {CONSTANT, ErrorCode, ErrorMessage, KAFKA, PERMISSION, Util} from './global';
import {FaultHandler} from './services/faulthandling.service';

// eslint-disable-next-line @typescript-eslint/no-var-requires
const pkg = require('../package.json');
const TARGET_TAG = 'APIs';
const OUT_FILE = process.argv[2] ?? `${pkg.name}-${pkg.version}-apis.yaml`;

const OPENAPI_30_DISALLOWED = ['if', 'then', 'else', 'errorMessage'];

function sanitize(obj: any): any {
    if (Array.isArray(obj)) return obj.map(sanitize);
    if (obj && typeof obj === 'object') {
        const result: Record<string, any> = {};
        for (const [k, v] of Object.entries(obj)) {
            if (!OPENAPI_30_DISALLOWED.includes(k)) {
                result[k] = sanitize(v);
            }
        }
        return result;
    }
    return obj;
}

function collectRefs(obj: any, refs: Set<string>): void {
    if (Array.isArray(obj)) { obj.forEach(v => collectRefs(v, refs)); return; }
    if (obj && typeof obj === 'object') {
        if (typeof obj.$ref === 'string') {
            const name = obj.$ref.replace('#/components/schemas/', '');
            refs.add(name);
        }
        for (const v of Object.values(obj)) collectRefs(v, refs);
    }
}

function resolveSchemas(schemas: Record<string, any>, initialRefs: Set<string>): Record<string, any> {
    const resolved = new Set<string>();
    const queue = [...initialRefs];
    while (queue.length) {
        const name = queue.pop()!;
        if (resolved.has(name) || !schemas[name]) continue;
        resolved.add(name);
        const nested = new Set<string>();
        collectRefs(schemas[name], nested);
        nested.forEach(n => { if (!resolved.has(n)) queue.push(n); });
    }
    return Object.fromEntries([...resolved].map(n => [n, schemas[n]]));
}

async function exportApisSpec(): Promise<void> {
    global.PERMISSION = PERMISSION;
    global.Util = Util;
    global.ErrorCode = ErrorCode;
    global.ErrorMessage = ErrorMessage;
    global.KAFKA = KAFKA;
    global.faultHandler = new FaultHandler();
    global.CONSTANT = CONSTANT;

    const config: ApplicationConfig = {
        rest: {
            port: +(process.env.PORT ?? 3000),
            host: process.env.HOST ?? 'localhost',
        },
    };

    const app = new ShastacloudInfrastructureApplication(config);
    await app.boot();

    const spec = await app.restServer.getApiSpec() as OpenApiSpec;

    const filteredPaths: Record<string, any> = {};

    for (const [path, pathItem] of Object.entries(spec.paths ?? {})) {
        if (!pathItem) continue;
        const filteredPathItem: Record<string, any> = {};

        for (const [method, operation] of Object.entries(pathItem as Record<string, any>)) {
            if (
                operation &&
                typeof operation === 'object' &&
                Array.isArray(operation.tags) &&
                operation.tags.includes(TARGET_TAG)
            ) {
                filteredPathItem[method] = operation;
            }
        }

        if (Object.keys(filteredPathItem).length > 0) {
            const exportedPath = path.startsWith('/v1/') ? path.slice(3) : path;
            filteredPaths[exportedPath] = filteredPathItem;
        }
    }

    if (Object.keys(filteredPaths).length === 0) {
        console.error(`No endpoints found with tag "${TARGET_TAG}".`);
        process.exit(1);
    }

    const usedRefs = new Set<string>();
    collectRefs(filteredPaths, usedRefs);
    const allSchemas = (spec.components as any)?.schemas ?? {};
    const filteredSchemas = resolveSchemas(allSchemas, usedRefs);

    const filteredSpec: OpenApiSpec = {
        ...spec,
        paths: filteredPaths,
        tags: (spec.tags ?? []).filter((t: any) => t.name === TARGET_TAG),
        components: {
            ...(spec.components as any),
            schemas: filteredSchemas,
        },
    };

    const yaml = yamlStringify(sanitize(filteredSpec));
    fs.writeFileSync(OUT_FILE, yaml, 'utf-8');
    console.log(`Exported ${Object.keys(filteredPaths).length} path(s) to ${OUT_FILE}`);

    await app.stop();
}

exportApisSpec().catch(err => {
    console.error('Failed to export APIs spec:', err);
    process.exit(1);
});
