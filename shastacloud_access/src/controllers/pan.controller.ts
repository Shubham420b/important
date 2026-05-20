import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { InfraDbDataSource, InfraDbDataSourceMaster, TmDbDataSource, TmDbDataSourceMaster } from "../datasources"
import { BaseLogger } from "../logging"
import { OrgUtility, APCommandsService } from "../services"
import { get, post, response, requestBody, param, HttpErrors, tags, del, RestBindings, Response, patch, Request, oas } from "@loopback/rest"
import { Pan, createPanRequestBodySpec, limitProperty } from "../models"
import { OrganizationRepository } from "../repositories"
import { repository } from "@loopback/repository"
import { includePassphrasesQuery, limitQueryParam, networkIdPath, offsetQueryParam, orderQueryParam, panIdPath, passphraseIdPath, panListColumnsQueryParam, panListFilter, panListOrderByQueryParam, searchQueryParam, qrPassphraseMapping } from "./properties"
import { 
    columnMapping, 
    searchableColumnMapping, 
    orderByColumnMapping, 
    defaultColumns, 
    defaultCountColumns,
    buildOrderByFromMapping
} from "./pan-mappings"
import * as QRCode from 'qrcode'
import { KafkaProducerHandler } from "../components/kafka/services/kafka-producer-handler.service"
import { KafkaBindings } from "../components/kafka/keys"
import { PromisePool } from '@supercharge/promise-pool'
import { UploadService } from "../services/upload.service"
import { MPSKAPI } from "../components/mpsk/services/mpsk-api"
import { MPSKBindings } from "../components/mpsk/keys"
export class PanController extends BaseLogger {

    constructor(
        @inject('datasources.tm_db') private tmDataSource: TmDbDataSource,
        @inject('datasources.infra_db') private infraDataSource: InfraDbDataSource,
        @inject('datasources.tm_db_master') private tmDataSourceMaster: TmDbDataSourceMaster,
        @inject('datasources.infra_db_master') private infraDataSourceMaster: InfraDbDataSourceMaster,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
        @inject(KafkaBindings.PRODUCER_HANDLER) private kafkaProducer: KafkaProducerHandler,
        @inject('services.UploadService') private uploadService: UploadService,
        @inject(MPSKBindings.MPSK_API) private mpskAPI: MPSKAPI,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject('services.ap-commands-service') private apCommandsService: APCommandsService,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    // Simple CSV escape helper
    private csvEscape(val: any): string {
        if (val === null || val === undefined) return '';
        let str = String(val);
        if (str.includes('"')) str = str.replace(/"/g, '""');
        if (/[",\n\r]/.test(str)) str = `"${str}"`;
        return str;
    }

    /**
     * Background processing logic for PAN import
     * Handles validation and creation of PANs from parsed CSV rows
     */
    private async processImportPanList(
        networkId: number,
        orgId: number,
        ssid: string,
        csvRows: any[],
        vlanRanges: any,
        authToken: string,
        isPreview: boolean
    ): Promise<any> {
    try {
        this.info(`Processing PAN import for network ${networkId}, preview: ${isPreview}`);

        // Convert parsed rows to panDataList
        const panDataList: any[] = [];
        for (const row of csvRows) {
            const rowNumber = row._rowNumber ?? null;
            const rowErrors: string[] = [];

            try {
                const pan = row.Pan?.trim();
                if (!pan || pan == undefined || pan == null) rowErrors.push('Pan is required');

                const vlan = parseInt(row.VLAN);
                if (isNaN(vlan)) rowErrors.push('Valid VLAN is required');

                const isVlanValid = this.vlanValidation(vlan, vlanRanges);
                if (!isVlanValid) {
                    rowErrors.push(`VLAN ${vlan} is not within allowed ranges`);
                }

                const passphrases: any[] = [];
                for (let i = 1; i <= 10; i++) {
                    const passphraseValue = row[`Passphrase_${i}`]?.trim();
                    if (passphraseValue && passphraseValue.length > 0) {
                        passphrases.push({ value: passphraseValue });
                    }
                }

                const panData: any = {
                    pan,
                    orgId,
                    vlan,
                    passphrases,
                };

                if (row.Name) panData.name = row.Name.trim() || null;
                if (row.Email) panData.email = row.Email.trim() || null;
                if (row['Phone Number']) panData.phoneNumber = row['Phone Number'].trim() || null;
                if (row['Unit Name']) panData.unitName = row['Unit Name'].trim() || null;
                if (row['Friendly Name']) panData.friendlyName = row['Friendly Name'].trim() || null;

                if (row['Upload Rate']) {
                    const uploadRate = parseInt(row['Upload Rate']);
                    panData.uploadRate = isNaN(uploadRate) ? null : uploadRate;
                }
                if (row['Download Rate']) {
                    const downloadRate = parseInt(row['Download Rate']);
                    panData.downloadRate = isNaN(downloadRate) ? null : downloadRate;
                }

                const enabledValue = row.Enabled?.trim()?.toLowerCase();
                if (!enabledValue || enabledValue == undefined || enabledValue == null) 
                    rowErrors.push('Enabled is required');
                if (row.Enabled) {
                    panData.enabled = enabledValue == 'true' ? true : false
                }

                if (row['Expires At']) {
                    const expiresAtValue = row['Expires At'].trim();
                    panData.expiresAt = expiresAtValue ? new Date(expiresAtValue).toISOString() : null;
                    try {
                        if(panData.expiresAt !== null) this.expiryDateValidation(panData.expiresAt);
                    } catch (expiryError) {
                        rowErrors.push(`Expiry timestamp must be greater than present time.`);
                    }
                }

                panDataList.push({
                    row: rowNumber,
                    ...panData,
                    error: rowErrors.length > 0 ? true : false,
                    errors: rowErrors.join('; ')
                });
            } catch (parseError: any) {
                this.error(`Row ${row._rowNumber}: Failed to parse - ${parseError.message || 'Unknown parsing error'}`);
            }
        }

        if (panDataList.length === 0) {
            const errorMsg = 'No valid PAN data found in CSV';
            this.error(errorMsg);
            if (isPreview) {
                Util.throwCustomError(400, errorMsg, ErrorCode.INVALID_CSV_FORMAT);
            }
            return { error: errorMsg };
        }

        // Validate passphrases
        this.info(`Validating passphrases for ${panDataList.length} PANs...`);
        const validation = await this.validateImportPassphrases(networkId, panDataList);

        // If preview: return parsed rows with validation info
        if (isPreview) {
            const rowErrorsByNumber = new Map<number, any[]>();
            for (const err of validation.errors || []) {
                const rowNum = err.row || 0;
                if (!rowErrorsByNumber.has(rowNum)) rowErrorsByNumber.set(rowNum, []);
                rowErrorsByNumber.get(rowNum)!.push(err);
            }

            return panDataList.map(p => {
                const passphraseErrs = rowErrorsByNumber.get(p.row) || [];
                
                // Combine field validation errors with passphrase validation errors
                const allErrors: any[] = [];
                
                // Add field validation errors (from panDataList)
                if (p.error && p.errors && p.errors.length > 0) {
                    allErrors.push({
                        row: p.row,
                        error: p.errors,
                    });
                }
                
                // Add passphrase validation errors (from validateImportPassphrases)
                allErrors.push(...passphraseErrs);
                
                return {
                    ...p,
                    error: allErrors.length > 0,
                    errors: allErrors
                };
            });
        }

        let isError = panDataList.some(p => p?.error === true);
        // If validation failed, log and return
        if (isError) {
            const result = {
                message: 'PAN import failed - Passphrase validation errors',
                total: panDataList.length,
                successful: 0,
                failed: panDataList.length,
                validationFailed: true,
                errors: validation.errors.map((err: any) => ({
                    row: err.row,
                    pan: err.pan,
                    error: err.error,
                    type: err.type
                }))
            };
            // In background mode, just log the result
            this.info(`Pan Import failed due to errors: ${JSON.stringify(result)}`);
            return result;
        }

        // Proceed to create PANs
        this.info(`Passphrase validation passed. Proceeding with PAN creation...`);
        let successCount = 0;
        let failedCount = 0;
        let totalCount = panDataList?.length;
        const identId: any = this.currentUser?.identityId;


        const concurrency = Math.min(20, panDataList.length);
        const { results: poolResults, errors: poolErrors } = await PromisePool
            .withConcurrency(concurrency)
            .for(panDataList)
            .process(async (panItem: any) => {
                try {
                    const result = await this.createPanInternal(networkId, ssid, panItem, authToken);
                    this.info(`Row ${panItem.row}: PAN ${panItem.pan} created successfully`);
                    successCount++;
                    let body: any = 
                    {
                        id: identId,
                        message: {
                            category: "IMPORT_PAN",
                            data: {
                                success: successCount,
                                failed: failedCount,
                                total: totalCount
                            }
                        }
                    }
                    
                    this.producer.send(
                        KAFKA.TOPIC.SEND_EVENT,
                        identId,
                        [{value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.SEND_EVENT,
                                data: body
                            }
                        })}]
                    );
                    return {
                        success: true,
                        row: panItem.row,
                        pan: panItem.pan,
                        result
                    };
                } catch (rowError: any) {
                    const errorMessage = rowError.message || 'Unknown error';
                    this.error(`Row ${panItem.row}: Failed to create PAN ${panItem.pan} - ${errorMessage}`);
                    failedCount++;
                    let body: any = 
                    {
                        id: identId,
                        message: {
                            category: "IMPORT_PAN",
                            data: {
                                success: successCount,
                                failed: failedCount,
                                total: totalCount
                            }
                        }
                    }
                    
                    this.producer.send(
                        KAFKA.TOPIC.SEND_EVENT,
                        identId,
                        [{value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.SEND_EVENT,
                                data: body
                            }
                        })}]
                    );
                    throw {
                        row: panItem.row,
                        pan: panItem.pan,
                        error: errorMessage
                    };
                }
            });

        // Prepare final result
        const successful = poolResults.filter((r: any) => r.success).length;
        const failed = poolErrors.length;
        const errors = poolErrors.map((err: any) => ({
            row: err.row,
            pan: err.pan,
            error: err.error
        }));

        const result = {
            message: 'PAN import completed',
            total: panDataList.length,
            successful,
            failed,
            errors,
        };

        this.info(`Import completed: ${successful}/${panDataList.length} PANs created successfully`);
        
        // TODO: In a production environment, you could:
        // - Store this result in a database/cache with a job ID
        // - Send a notification/webhook when complete
        // - Publish to a message queue/event system
        
        return result;

    } catch (error: any) {
        this.error(`processImportPanList: Error during background processing:`, error);
        throw error;
    }
}


    /**
     * Parse a single CSV row handling quoted values and escaped quotes
     * @param row - CSV row string
     * @returns Array of values
     */
    private parseCSVRow(row: string): string[] {
        const values: string[] = [];
        let current = '';
        let inQuotes = false;

        for (let i = 0; i < row.length; i++) {
            const char = row[i];
            const nextChar = row[i + 1];

            if (char === '"') {
                if (inQuotes && nextChar === '"') {
                    // Escaped quote
                    current += '"';
                    i++; // Skip next quote
                } else {
                    // Toggle quote state
                    inQuotes = !inQuotes;
                }
            } else if (char === ',' && !inQuotes) {
                // End of value
                values.push(current);
                current = '';
            } else {
                current += char;
            }
        }

        // Add last value
        values.push(current);

        return values;
    }

    /**
     * Converts CSV data to an array of JSON objects
     * @param csvData - Raw CSV string
     * @param headers - Array of header names (if not provided, first row is used as headers)
     * @returns Array of objects where each object represents a CSV row
     */
    private parseCSVToJSON(csvData: string, headers?: string[]): any[] {
        const lines = csvData.trim().split('\n');
        
        if (lines.length === 0) {
            return [];
        }

        // If headers not provided, use first line as headers
        let headerRow: string[];
        let startIndex: number;
        
        if (headers && headers.length > 0) {
            headerRow = headers;
            startIndex = 0;
        } else {
            headerRow = this.parseCSVRow(lines[0]).map((h: string) => h.trim().replace(/^"|"$/g, ''));
            startIndex = 1;
        }

        const jsonArray: any[] = [];

        // Parse each data row
        for (let i = startIndex; i < lines.length; i++) {
            const line = lines[i].trim();
            if (!line) continue; // Skip empty lines

            const values = this.parseCSVRow(line);
            const rowObject: any = {
                _rowNumber: headers ? i + 1 : i  // Track original row number
            };

            // Map each value to its corresponding header
            for (let j = 0; j < headerRow.length; j++) {
                const header = headerRow[j];
                const value = values[j]?.trim() || null;
                rowObject[header] = value;
            }

            jsonArray.push(rowObject);
        }

        return jsonArray;
    }

    private validatePassphrases(passphrases: any): void {

        passphrases?.forEach((passphrase: any, index: number) => {
            if (!passphrase || typeof passphrase !== 'object') {
                Util.throwCustomError(
                    422,
                    `${ErrorMessage.PASSPHRASE_INVALID_OBJECT} (index ${index})`,
                    ErrorCode.PASSPHRASE_INVALID_OBJECT,
                )
            }

            if (!passphrase?.value) {
                Util.throwCustomError(
                    422,
                    `${ErrorMessage.PASSPHRASE_VALUE_MISSING} (index ${index})`,
                    ErrorCode.PASSPHRASE_VALUE_MISSING,
                )
            }

            if (typeof passphrase?.value !== 'string') {
                Util.throwCustomError(
                    422,
                    `${ErrorMessage.PASSPHRASE_VALUE_NOT_STRING} (index ${index})`,
                    ErrorCode.PASSPHRASE_VALUE_NOT_STRING,
                )
            }

            if (passphrase?.value.length < 8) {
                Util.throwCustomError(
                    422,
                    `${ErrorMessage.PASSPHRASE_MIN_LENGTH} (index ${index})`,
                    ErrorCode.PASSPHRASE_MIN_LENGTH,
                )
            }

            if (passphrase?.value.length > 63) {
                Util.throwCustomError(
                    422,
                    `${ErrorMessage.PASSPHRASE_MAX_LENGTH} (index ${index})`,
                    ErrorCode.PASSPHRASE_MAX_LENGTH,
                )
            }
        });
    }

    private async checkPassphraseExists(networkId: number, passphrases: string[]): Promise<boolean> {
        const checkQuery = `
            SELECT pp.passphrase 
            FROM pan_passphrases pp
            INNER JOIN pan p ON pp.pan_id = p.pan_id
            WHERE p.network_id = $1 and pp.is_active = true
            AND pp.passphrase = ANY($2::text[])
        `;
        
        const duplicateCheck: any = await this.tmDataSource.execute(checkQuery, [
            networkId,
            passphrases
        ]);

        return duplicateCheck && duplicateCheck.length > 0;
    }


    /**
     * Validate passphrases for CSV import
     * Checks for:
     * 1. Duplicate passphrases within the CSV
     * 2. Duplicate passphrases against existing database records
     * Returns detailed errors with row numbers
     */
    private async validateImportPassphrases(
        networkId: number,
        panDataList: any[]
    ): Promise<{ isValid: boolean; errors: any[] }> {
        const errors: any[] = [];
        const csvPassphrases = new Map<string, number[]>(); // passphrase -> [row numbers]
        
        // STEP 1: Check for duplicates within CSV
        for (const panItem of panDataList) {
            const { row, passphrases, pan } = panItem;
            
            if (passphrases && Array.isArray(passphrases)) {
                // Check for duplicates within the same PAN's passphrases
                const passphraseValues = passphrases.map((p: any) => p.value);
                const duplicatesInRow = passphraseValues.filter(
                    (val: string, idx: number) => passphraseValues.indexOf(val) !== idx
                );
                
                if (duplicatesInRow.length > 0) {
                    errors.push({
                        row: row,
                        error: `Duplicate passphrases within same PAN`,
                    });
                    // Skip tracking passphrases for this row since it has internal duplicates
                    continue;
                }
                
                // Track passphrases across all rows (only if no duplicates within same row)
                for (const passphrase of passphrases) {
                    const value = passphrase.value;
                    if (!csvPassphrases.has(value)) {
                        csvPassphrases.set(value, []);
                    }
                    csvPassphrases.get(value)!.push(row);
                }
            }
        }
        
        // STEP 2: Check for duplicates across different rows in CSV
        for (const [passphrase, rows] of csvPassphrases.entries()) {
            if (rows.length > 1) {
                // This passphrase appears in multiple rows
                for (const rowNum of rows) {
                    const panItem = panDataList.find(p => p.row === rowNum);
                    if (panItem) {
                        errors.push({
                            row: rowNum,
                            error: `Passphrase "${passphrase}" is duplicated in CSV rows: ${rows.join(', ')}`,
                        });
                    }
                }
            }
        }
        
        // STEP 3: Check for duplicates against database
        if (csvPassphrases.size > 0) {
            const allPassphrases = Array.from(csvPassphrases.keys());
            
            try {
                const dbCheckQuery = `
                    SELECT pp.passphrase, p.pan
                    FROM pan_passphrases pp
                    INNER JOIN pan p ON pp.pan_id = p.pan_id
                    WHERE p.network_id = $1 
                        AND pp.is_active = true 
                        AND p.is_active = true
                        AND pp.passphrase = ANY($2::text[])
                `;
                
                const dbDuplicates: any = await this.tmDataSource.execute(dbCheckQuery, [
                    networkId,
                    allPassphrases
                ]);
                
                if (dbDuplicates && dbDuplicates.length > 0) {
                    // Create a map of duplicate passphrases from DB
                    const dbPassphraseMap = new Map<string, string>();
                    for (const dup of dbDuplicates) {
                        dbPassphraseMap.set(dup.passphrase, dup.pan);
                    }
                    
                    // Find which rows have passphrases that exist in DB
                    for (const panItem of panDataList) {
                        const { row, passphrases, pan } = panItem;
                        
                        if (passphrases && Array.isArray(passphrases)) {
                            const duplicatePassphrases: string[] = [];
                            
                            for (const passphrase of passphrases) {
                                if (dbPassphraseMap.has(passphrase.value)) {
                                    duplicatePassphrases.push(
                                        `"${passphrase.value}" (exists in PAN: ${dbPassphraseMap.get(passphrase.value)})`
                                    );
                                }
                            }
                            
                            if (duplicatePassphrases.length > 0) {
                                errors.push({
                                    row: row,
                                    error: `Passphrase(s) already exist: ${duplicatePassphrases.join(', ')}`,
                                });
                            }
                        }
                    }
                }
            } catch (dbError: any) {
                this.error(`Error checking passphrases in database: ${dbError.message}`);
                errors.push({
                    row: 0,
                    pan: 'N/A',
                    error: `Database validation error: ${dbError.message}`,
                    type: 'DB_ERROR'
                });
            }
        }
        
        // Remove duplicate errors for the same row (keep unique errors per row)
        const uniqueErrors = errors.filter((error, index, self) => 
            index === self.findIndex(e => 
                e.row === error.row && e.error === error.error
            )
        );
        
        return {
            isValid: uniqueErrors.length === 0,
            errors: uniqueErrors
        };
    }

    private buildCsvHeaders(requestedColumns: string[], includePassphrases: boolean = false): string {
        // Default headers that are always included
        const defaultHeaders = ['Pan Id', 'Org Id', 'Network Id'];
        const headers = [...defaultHeaders];
        
        // Add requested columns if they're not already in default headers
        if (requestedColumns && requestedColumns.length > 0) {
            requestedColumns.forEach(col => {
                if (col && col.trim().length > 0) {
                    // Only include columns that are in columnMapping
                    if (col === 'Contact') {
                        // Special handling for "Contact" - expands to Name and Email
                        if (!headers.includes('Name')) {
                            headers.push('Name');
                        }
                        if (!headers.includes('Email')) {
                            headers.push('Email');
                        }
                    } else if (col === 'Expires At') {
                        // Special handling for "Expires At"
                        if (!headers.includes('Expires On')) {
                            headers.push('Expires On');
                        }
                    }
                    else if (columnMapping[col]) {
                        // Only add column if it exists in columnMapping and not already in headers
                        if (!headers.includes(col)) {
                            headers.push(col);
                        }
                    }
                    // If column is not in columnMapping, it will be silently ignored
                }
            });
        }

        // Add passphrase columns based on includePassphrases flag
        if (includePassphrases) {
            // Add 20 columns: passphrase1, passphrase1_lastUsed, passphrase2, passphrase2_lastUsed, ...
            for (let i = 1; i <= 10; i++) {
                headers.push(`Passphrase${i}`);
                headers.push(`Passphrase${i}_LastUsed`);
            }
        } else {
            // Add 10 columns: passphrase1_lastUsed, passphrase2_lastUsed, ...
            for (let i = 1; i <= 10; i++) {
                headers.push(`Passphrase${i}_LastUsed`);
            }
        }

        return headers.join(',');
    }

    private convertToCSV(data: any[], requestedColumns: string[], includePassphrases: boolean = false): string {
        if (!data || data.length === 0) {
            return '';
        }

        // Build headers - get the actual headers that will be used
        const headersString = this.buildCsvHeaders(requestedColumns, includePassphrases);
        const headersList = headersString.split(',');
        
        // Build rows
        const rows = data.map(pan => {
            const row: any[] = [];

            // Map each header to its corresponding value
            headersList.forEach(header => {
                if (header === 'Pan Id') {
                    row.push(pan.panId || '');
                } else if (header === 'Org Id') {
                    row.push(pan.orgId || '');
                } else if (header === 'Network Id') {
                    row.push(pan.networkId || '');
                } else if (header === 'Pan') {
                    row.push(this.escapeCsvValue(pan.pan));
                } else if (header === 'Name') {
                    row.push(this.escapeCsvValue(pan.name));
                } else if (header === 'Email') {
                    row.push(this.escapeCsvValue(pan.email));
                } else if (header === 'Phone Number') {
                    row.push(this.escapeCsvValue(pan.phoneNumber));
                } else if (header === 'Unit Name') {
                    row.push(this.escapeCsvValue(pan.unitName));
                } else if (header === 'Friendly Name') {
                    row.push(this.escapeCsvValue(pan.friendlyName));
                } else if (header === 'Enabled') {
                    row.push(pan.enabled !== undefined ? pan.enabled : '');
                } else if (header === 'VLAN') {
                    row.push(pan.vlan || '');
                } else if (header === 'Upload Rate') {
                    row.push(pan.uploadRate || '');
                } else if (header === 'Download Rate') {
                    row.push(pan.downloadRate || '');
                } else if (header === 'Expires On') {
                    // Convert to ISO 8601 format if it's a valid date
                    if (pan.expiresAt instanceof Date) {
                        row.push(pan.expiresAt.toISOString());
                    } else {
                        row.push('');
                    }
                } else if (header === 'Status') {
                    row.push(this.escapeCsvValue(pan.status));
                } else if (header === 'Last Login') {
                    row.push(pan.lastLogin || '');
                } else if (header.startsWith('Passphrase')) {
                    // Handle passphrase columns (Passphrase1, Passphrase1_LastUsed, etc.)
                    const match = header.match(/Passphrase(\d+)(_LastUsed)?/);
                    if (match) {
                        const passphraseIndex = parseInt(match[1]) - 1; // Convert to 0-based index
                        const isLastUsed = match[2] !== undefined;
                        
                        if (pan.passphrases && pan.passphrases[passphraseIndex]) {
                            if (isLastUsed) {
                                // Add lastUsed timestamp in ISO format
                                const lastUsed = pan.passphrases[passphraseIndex].lastUsed;
                                if (lastUsed) {
                                    // Convert to ISO string if it's a Date object, otherwise use as-is
                                    const isoTimestamp = lastUsed instanceof Date ? lastUsed.toISOString() : lastUsed;
                                    row.push(this.escapeCsvValue(isoTimestamp));
                                } else {
                                    row.push('');
                                }
                            } else {
                                // Add passphrase value only if includePassphrases is true
                                if (includePassphrases) {
                                    row.push(this.escapeCsvValue(pan.passphrases[passphraseIndex].value));
                                } else {
                                    row.push('');
                                }
                            }
                        } else {
                            // No passphrase at this index
                            row.push('');
                        }
                    } else {
                        row.push('');
                    }
                } else {
                    // **NEW: Default case for unrecognized headers**
                    row.push('');
                }
            }
        );

            return row.join(',');
        });

        return headersString + '\n' + rows.join('\n');
    }

    private escapeCsvValue(value: any): string {
        if (value === null || value === undefined) {
            return '';
        }
        
        const stringValue = String(value);
        
        // If value contains comma, newline, or quote, wrap in quotes and escape quotes
        if (stringValue.includes(',') || stringValue.includes('\n') || stringValue.includes('"')) {
            return '"' + stringValue.replace(/"/g, '""') + '"';
        }
        
        return stringValue;
    }

    /**
     * Centralized method to sync PAN passphrases with MPSK service
     * Handles all MPSK operations: enabled status changes, deletions, updates, insertions, and metadata updates
     */
    private async syncPANToMPSK(
        networkId: number,
        panId: number,
        ssid: string,
        authToken: string,
        originalPan: any,
        updatedPan: any,
        updateData: any,
        passphraseChanges: { deleted: any[], updated: any[], inserted: any[], leftOver?: any[] },
        idsToDelete: number[],
        idsToUpdate: number[]
    ): Promise<void> {
        try {
            // Case 1: Handle deleted passphrases
            if (idsToDelete.length > 0) {
                const delEntryList = passphraseChanges.deleted.map(d => d.passphrase);
                this.info('Passphrases to delete from MPSK:', passphraseChanges.deleted);

                const mpskDeletePayload = {
                    db_name: `network_${networkId}`,
                    entry_list: delEntryList,
                };
                
                this.info(`Deleting ${delEntryList.length} passphrases from MPSK service for PAN ${panId} during update`);
                const mpskDeleteResult = await this.mpskAPI.deletePassphrases(mpskDeletePayload);
                if (mpskDeleteResult.success) {
                    this.info(`Successfully deleted passphrases from MPSK service for PAN ${panId} during update`);
                } else {
                    this.warn(`MPSK deletion partially failed for PAN ${panId} during update: ${JSON.stringify(mpskDeleteResult)}`);
                }
            }

            // Case 2: Handle updated passphrases (value changed)
            if (passphraseChanges.updated.length > 0) {
                // Delete old passphrases from MPSK
                const oldPassphrases = passphraseChanges.updated.map(u => u.oldValue);
                const mpskDeletePayload = {
                    db_name: `network_${networkId}`,
                    entry_list: oldPassphrases,
                };
                
                this.info(`Deleting ${oldPassphrases.length} old passphrases from MPSK service for PAN ${panId} during update`);
                const mpskDeleteResult = await this.mpskAPI.deletePassphrases(mpskDeletePayload);
                if (mpskDeleteResult.success) {
                    this.info(`Successfully deleted old passphrases from MPSK service for PAN ${panId}`);
                } else {
                    this.warn(`MPSK deletion of old passphrases partially failed for PAN ${panId}: ${JSON.stringify(mpskDeleteResult)}`);
                }

                // Create new passphrases in MPSK
                const entryList = passphraseChanges.updated.map((u: any) => ({
                    psk: u.newValue,
                    created: u.createdAt,
                    expires: updatedPan.expiresAt || null,
                    enabled: updatedPan.enabled,
                    vlan_id: updatedPan.vlan,
                    ratelimit_tx: updatedPan.uploadRate || null,
                    ratelimit_rx: updatedPan.downloadRate || null,
                    user_id: updatedPan.friendlyName || null,
                    psk_id: u.id,
                    pan_id: panId,
                }));

                this.info(`Entry list for updated passphrases in MPSK:`, entryList);

                const mpskInsertPayload = {
                    db_name: `network_${networkId}`,
                    auth_token: authToken,
                    ssids: [ssid],
                    entry_list: entryList,
                };
                
                this.info(`Creating ${passphraseChanges.updated.length} new passphrases in MPSK service for PAN ${panId}`);
                const mpskInsertResult = await this.mpskAPI.addPassphrases(mpskInsertPayload);
                if (mpskInsertResult.success) {
                    this.info(`Successfully created new passphrases in MPSK service for PAN ${panId}`);
                } else {
                    this.warn(`MPSK creation of new passphrases partially failed for PAN ${panId}: ${JSON.stringify(mpskInsertResult)}`);
                }
            }

            // Case 3: Handle inserted passphrases
            if (passphraseChanges.inserted.length > 0) {
                const entryList = passphraseChanges.inserted.map((p: any) => ({
                    psk: p.passphrase,
                    created: p.created_at,
                    expires: updatedPan.expiresAt || null,
                    enabled: updatedPan.enabled,
                    vlan_id: updatedPan.vlan,
                    ratelimit_tx: updatedPan.uploadRate || null,
                    ratelimit_rx: updatedPan.downloadRate || null,
                    user_id: updatedPan.friendlyName || null,
                    psk_id: p.id,
                    pan_id: panId,
                }));

                const mpskInsertPayload = {
                    db_name: `network_${networkId}`,
                    auth_token: authToken,
                    ssids: [ssid],
                    entry_list: entryList,
                };
                
                this.info(`Inserting ${passphraseChanges.inserted.length} passphrases into MPSK service for PAN ${panId}`);
                const mpskInsertResult = await this.mpskAPI.addPassphrases(mpskInsertPayload);
                if (mpskInsertResult.success) {
                    this.info(`Successfully inserted passphrases into MPSK service for PAN ${panId}`);
                } else {
                    this.warn(`MPSK insertion partially failed for PAN ${panId}: ${JSON.stringify(mpskInsertResult)}`);
                }
            }

            // Case 4: Handle metadata updates for remaining passphrases
            if ((originalPan.upload_rate !== updateData.uploadRate && updateData.uploadRate !== undefined) || 
                (originalPan.download_rate !== updateData.downloadRate && updateData.downloadRate !== undefined) || 
                (originalPan.expires_at !== updateData.expiresAt && updateData.expiresAt !== undefined) || 
                (originalPan.vlan !== updateData.vlan && updateData.vlan !== undefined) ||
                (originalPan.friendly_name !== updateData.friendlyName && updateData.friendlyName !== undefined) ||
                (originalPan.enabled !== updateData.enabled && updateData.enabled !== undefined)) {

                // Get all active passphrases NOT being deleted, updated, or inserted
                const changedPassphraseIds = [
                    ...idsToDelete,
                    ...idsToUpdate,
                    ...passphraseChanges.inserted.map(i => i.id)
                ];

                let remainingPassphrasesQuery = `
                    SELECT 
                        passphrase_id as "passphraseId",
                        passphrase,
                        created_at as "createdAt"
                    FROM pan_passphrases 
                    WHERE pan_id = $1 AND is_active = true
                `;

                const queryParams: any[] = [panId];

                if (changedPassphraseIds.length > 0) {
                    remainingPassphrasesQuery += ` AND passphrase_id != ALL($2::int[])`;
                    queryParams.push(changedPassphraseIds);
                }

                const remainingPassphrases: any = await this.tmDataSource.execute(remainingPassphrasesQuery, queryParams);

                // Store leftover passphrases in passphraseChanges for rollback
                passphraseChanges.leftOver = remainingPassphrases || [];

                if (remainingPassphrases && remainingPassphrases.length > 0) {
                    const pskUpdates = remainingPassphrases.map((p: any) => ({
                        pan_id: panId,
                        psk_id: p.passphraseId,
                        psk: p.passphrase,
                        ...(originalPan.upload_rate !== updateData.uploadRate ? { ratelimit_tx: updateData.uploadRate } : {}),
                        ...(originalPan.download_rate !== updateData.downloadRate ? { ratelimit_rx: updateData.downloadRate } : {}),
                        ...(originalPan.expires_at !== updateData.expiresAt ? { expires: updateData.expiresAt } : {}),
                        ...(originalPan.vlan !== updateData.vlan ? { vlan_id: updateData.vlan } : {}),
                        ...(originalPan.friendly_name !== updateData.friendlyName ? { user_id: updateData.friendlyName } : {}),
                        ...(originalPan.enabled !== updateData.enabled ? { enabled: updateData.enabled } : {}),
                    }));
                    
                    const mpskUpdatePayload = {
                        db_name: `network_${networkId}`,
                        entry_list: pskUpdates,
                    };

                    this.info(`Updating metadata for ${remainingPassphrases.length} passphrases in MPSK service`);
                    const mpskUpdateResult = await this.mpskAPI.updatePassphrases(mpskUpdatePayload);
                    if (mpskUpdateResult.success) {
                        this.info(`Successfully updated metadata for passphrases in MPSK service`);
                    } else {
                        this.warn(`MPSK metadata update partially failed: ${JSON.stringify(mpskUpdateResult)}`);
                    }
                }
            }
        } catch (error: any) {
            this.error(`syncPANToMPSK: Error syncing PAN ${panId} to MPSK service: ${error.message}`);
            throw error;
        }
    }

    /**
     * Rollback MPSK service changes when database operations fail
     * Restores MPSK to match the original database state
     */
    private async rollbackMPSKChanges(
        networkId: number,
        panId: number,
        ssid: string,
        originalPan: any,
        passphraseChanges: { deleted: any[], updated: any[], inserted: any[], leftOver?: any[] },
    ): Promise<void> {
        try {
            this.info(`Rolling back MPSK changes for PAN ${panId}`);

            // 1. Restore deleted passphrases back to MPSK
            if (passphraseChanges.deleted.length > 0) {
                try {
                    const entryList = passphraseChanges.deleted.map(d => ({
                        psk: d.passphrase,
                        // Use original PAN values
                        expires: originalPan.expires_at || null,
                        enabled: originalPan.enabled,
                        vlan_id: originalPan.vlan,
                        ratelimit_tx: originalPan.upload_rate || null,
                        ratelimit_rx: originalPan.download_rate || null,
                        user_id: originalPan.friendly_name || null,
                        psk_id: d.id,
                        pan_id: panId,
                    }));

                    const mpskRestorePayload = {
                        db_name: `network_${networkId}`,
                        ssids: [ssid],
                        entry_list: entryList,
                    };

                    this.info(`Restoring ${passphraseChanges.deleted.length} deleted passphrases to MPSK`);
                    const mpskRestoreResult = await this.mpskAPI.addPassphrases(mpskRestorePayload);
                    if (mpskRestoreResult.success) {
                        this.info(`Successfully restored deleted passphrases to MPSK`);
                    } else {
                        this.warn(`MPSK restoration of deleted passphrases partially failed: ${JSON.stringify(mpskRestoreResult)}`);
                    }
                } catch (restoreError: any) {
                    this.error(`Failed to restore deleted passphrases to MPSK: ${restoreError.message}`);
                }
            }

            // 2. Delete newly inserted passphrases from MPSK
            if (passphraseChanges.inserted.length > 0) {
                try {
                    const insertedPassphrases = passphraseChanges.inserted.map(i => i.passphrase);
                    const mpskDeletePayload = {
                        db_name: `network_${networkId}`,
                        entry_list: insertedPassphrases,
                    };

                    this.info(`Deleting ${passphraseChanges.inserted.length} newly inserted passphrases from MPSK`);
                    const mpskDeleteResult = await this.mpskAPI.deletePassphrases(mpskDeletePayload);
                    if (mpskDeleteResult.success) {
                        this.info(`Successfully deleted newly inserted passphrases from MPSK`);
                    } else {
                        this.warn(`MPSK deletion of newly inserted passphrases partially failed: ${JSON.stringify(mpskDeleteResult)}`);
                    }
                } catch (deleteError: any) {
                    this.error(`Failed to delete newly inserted passphrases from MPSK: ${deleteError.message}`);
                }
            }

            // 3. Revert updated passphrases (delete new values, restore old values)
            if (passphraseChanges.updated.length > 0) {
                try {
                    // Delete new values from MPSK
                    const newValues = passphraseChanges.updated.map(u => u.newValue);
                    const mpskDeletePayload = {
                        db_name: `network_${networkId}`,
                        entry_list: newValues,
                    };

                    this.info(`Deleting ${passphraseChanges.updated.length} new passphrase values from MPSK`);
                    const mpskDeleteResult = await this.mpskAPI.deletePassphrases(mpskDeletePayload);
                    if (mpskDeleteResult.success) {
                        this.info(`Successfully deleted new passphrase values from MPSK`);
                    } else {
                        this.warn(`MPSK deletion of new values partially failed: ${JSON.stringify(mpskDeleteResult)}`);
                    }

                    // Restore old values to MPSK
                    const entryList = passphraseChanges.updated.map(u => ({
                        psk: u.oldValue,
                        created: u.createdAt,
                        expires: originalPan.expires_at || null,
                        enabled: originalPan.enabled,
                        vlan_id: originalPan.vlan,
                        ratelimit_tx: originalPan.upload_rate || null,
                        ratelimit_rx: originalPan.download_rate || null,
                        user_id: originalPan.friendly_name || null,
                        psk_id: u.id,
                        pan_id: panId,
                    }));

                    const mpskRestorePayload = {
                        db_name: `network_${networkId}`,
                        ssids: [ssid],
                        entry_list: entryList,
                    };

                    this.info(`Restoring ${passphraseChanges.updated.length} old passphrase values to MPSK`);
                    const mpskRestoreResult = await this.mpskAPI.addPassphrases(mpskRestorePayload);
                    if (mpskRestoreResult.success) {
                        this.info(`Successfully restored old passphrase values to MPSK`);
                    } else {
                        this.warn(`MPSK restoration of old values partially failed: ${JSON.stringify(mpskRestoreResult)}`);
                    }
                } catch (revertError: any) {
                    this.error(`Failed to revert updated passphrases in MPSK: ${revertError.message}`);
                }
            }

            // 4. Revert metadata updates for leftover passphrases
            if (passphraseChanges.leftOver && passphraseChanges.leftOver.length > 0) {
                try {
                    const pskUpdates = passphraseChanges.leftOver.map((p: any) => ({
                        pan_id: panId,
                        psk_id: p.passphraseId,
                        psk: p.passphrase,
                        ratelimit_tx: originalPan.upload_rate || null,
                        ratelimit_rx: originalPan.download_rate || null,
                        expires: originalPan.expires_at || null,
                        vlan_id: originalPan.vlan,
                        user_id: originalPan.friendly_name || null,
                        enabled: originalPan.enabled,
                    }));
                    
                    const mpskUpdatePayload = {
                        db_name: `network_${networkId}`,
                        entry_list: pskUpdates,
                    };

                    this.info(`Reverting metadata for ${passphraseChanges.leftOver.length} leftover passphrases to original values`);
                    const mpskUpdateResult = await this.mpskAPI.updatePassphrases(mpskUpdatePayload);
                    if (mpskUpdateResult.success) {
                        this.info(`Successfully reverted metadata for leftover passphrases in MPSK`);
                    } else {
                        this.warn(`MPSK metadata rollback partially failed: ${JSON.stringify(mpskUpdateResult)}`);
                    }
                } catch (metadataRollbackError: any) {
                    this.error(`Failed to rollback metadata updates in MPSK: ${metadataRollbackError.message}`);
                }
            }

            this.info(`MPSK rollback completed for PAN ${panId}`);
        } catch (mpskRollbackError: any) {
            this.error(`MPSK rollback failed: ${mpskRollbackError.message}`);
            // Log but don't throw - database rollback is more critical
        }
    }

    /**
     * Get fields that actually need to be updated by comparing DB state with request body
     * @param networkId - Network ID
     * @param panId - PAN ID
     * @param requestBody - Original request body from the API
     * @returns Object containing only fields that need updating
     */
    private async getActualUpdateFields(
        networkId: number,
        panId: number,
        requestBody: any,
        dbPan: any
    ): Promise<{
        hasChanges: boolean;
        updateData: any;
        fieldChanges: {
            pan?: boolean;
            vlan?: boolean;
            enabled?: boolean;
            name?: boolean;
            email?: boolean;
            phoneNumber?: boolean;
            unitName?: boolean;
            friendlyName?: boolean;
            uploadRate?: boolean;
            downloadRate?: boolean;
            expiresAt?: boolean;
        };
    }> {
        try {
            const updateData: any = {};
            const fieldChanges: any = {};
    
            // Helper function to normalize values for comparison
            const normalizeValue = (value: any): any => {
                if (value === null || value === undefined || value === '') {
                    return null;
                }
                return value;
            };
    
            // Helper function to compare dates
            const compareDates = (dbDate: any, requestDate: any): boolean => {
                if (dbDate === null && requestDate === null) return false;
                if (dbDate === null || requestDate === null) return true;
                
                const dbTime = new Date(dbDate).getTime();
                const reqTime = new Date(requestDate).getTime();
                return dbTime !== reqTime;
            };
    
            // Compare each field only if it's present in the request body
            
            // PAN (string)
            if (requestBody.pan !== undefined) {
                const dbValue = normalizeValue(dbPan.pan);
                const reqValue = normalizeValue(requestBody.pan);
                if (dbValue !== reqValue) {
                    updateData.pan = requestBody.pan;
                    fieldChanges.pan = true;
                }
            }
    
            // VLAN (number)
            if (requestBody.vlan !== undefined) {
                const dbValue = dbPan.vlan;
                const reqValue = requestBody.vlan;
                if (dbValue !== reqValue) {
                    updateData.vlan = requestBody.vlan;
                    fieldChanges.vlan = true;
                }
            }
    
            // Enabled (boolean)
            if (requestBody.enabled !== undefined) {
                const dbValue = dbPan.enabled;
                const reqValue = requestBody.enabled;
                if (dbValue !== reqValue) {
                    updateData.enabled = requestBody.enabled;
                    fieldChanges.enabled = true;
                }
            }
    
            // Name (string, nullable)
            if (requestBody.name !== undefined) {
                const dbValue = normalizeValue(dbPan.name);
                const reqValue = normalizeValue(requestBody.name);
                if (dbValue !== reqValue) {
                    updateData.name = requestBody.name;
                    fieldChanges.name = true;
                }
            }
    
            // Email (string, nullable)
            if (requestBody.email !== undefined) {
                const dbValue = normalizeValue(dbPan.email);
                const reqValue = normalizeValue(requestBody.email);
                if (dbValue !== reqValue) {
                    updateData.email = requestBody.email;
                    fieldChanges.email = true;
                }
            }
    
            // Phone Number (string, nullable)
            if (requestBody.phoneNumber !== undefined) {
                const dbValue = normalizeValue(dbPan.phoneNumber);
                const reqValue = normalizeValue(requestBody.phoneNumber);
                if (dbValue !== reqValue) {
                    updateData.phoneNumber = requestBody.phoneNumber;
                    fieldChanges.phoneNumber = true;
                }
            }
    
            // Unit Name (string, nullable)
            if (requestBody.unitName !== undefined) {
                const dbValue = normalizeValue(dbPan.unitName);
                const reqValue = normalizeValue(requestBody.unitName);
                if (dbValue !== reqValue) {
                    updateData.unitName = requestBody.unitName;
                    fieldChanges.unitName = true;
                }
            }
    
            // Friendly Name (string, nullable)
            if (requestBody.friendlyName !== undefined) {
                const dbValue = normalizeValue(dbPan.friendlyName);
                const reqValue = normalizeValue(requestBody.friendlyName);
                if (dbValue !== reqValue) {
                    updateData.friendlyName = requestBody.friendlyName;
                    fieldChanges.friendlyName = true;
                }
            }
    
            // Upload Rate (number, nullable)
            if (requestBody.uploadRate !== undefined) {
                const dbValue = normalizeValue(dbPan.uploadRate);
                const reqValue = normalizeValue(requestBody.uploadRate);
                if (dbValue !== reqValue) {
                    updateData.uploadRate = requestBody.uploadRate;
                    fieldChanges.uploadRate = true;
                }
            }
    
            // Download Rate (number, nullable)
            if (requestBody.downloadRate !== undefined) {
                const dbValue = normalizeValue(dbPan.downloadRate);
                const reqValue = normalizeValue(requestBody.downloadRate);
                if (dbValue !== reqValue) {
                    updateData.downloadRate = requestBody.downloadRate;
                    fieldChanges.downloadRate = true;
                }
            }
    
            // Expires At (datetime, nullable)
            if (requestBody.expiresAt !== undefined) {
                if (compareDates(dbPan.expiresAt, requestBody.expiresAt)) {
                    updateData.expiresAt = requestBody.expiresAt;
                    fieldChanges.expiresAt = true;
                }
            }
    
            // Passphrases (always include if present in request body)
            if (requestBody.passphrases !== undefined) {
                updateData.passphrases = requestBody.passphrases;
                fieldChanges.passphrases = true;
            }
    
            // Check if there are any changes
            const hasChanges = Object.keys(fieldChanges).length > 0;
    
            this.info(`Field comparison complete: ${hasChanges ? 'Changes detected' : 'No changes detected'}`);
            if (hasChanges) {
                this.info(`Fields to update: ${Object.keys(fieldChanges).join(', ')}`);
            }
    
            return {
                hasChanges,
                updateData,
                fieldChanges
            };
    
        } catch (error: any) {
            this.error(`getActualUpdateFields: Error: ${error.message}`);
            throw error;
        }
    }

    /**
     * Validate if a VLAN number falls within allowed VLAN ranges
     * @param vlan - VLAN number to validate
     * @param vlanRanges - Array of VLAN range objects with start and end properties
     * @returns boolean - true if VLAN is valid (within any range), false otherwise
     * @throws Error if vlanRanges is invalid
     */
    private vlanValidation(vlan: number, vlanRanges: Array<{ start: number; end: number }>): boolean {
        try {
            // Check if VLAN falls within any of the provided ranges
            for (const range of vlanRanges) {
    
                // Check if VLAN is within this range (inclusive)
                if (vlan >= range?.start && vlan <= range?.end) {
                    return true;
                }
            }
    
            // VLAN doesn't fall within any range
            const rangeStrings = vlanRanges.map(r => `[${r.start}-${r.end}]`).join(', ');
            this.info(`VLAN ${vlan} is invalid - not within allowed ranges: ${rangeStrings}`);
            return false;
    
        } catch (error: any) {
            this.error(`vlanValidation: Error: ${error.message}`);
            throw error;
        }
    }

    private expiryDateValidation(expiresAt: any): boolean {
        const expiresAtDate = new Date(expiresAt);
        const now = new Date();
        
        // Check if the date is valid
        if (isNaN(expiresAtDate.getTime())) {
            this.error(`Invalid expiresAt date format: ${expiresAt}`);
            Util.throwCustomError(
                422,
                'Expiry timestamp must be a valid date-time in ISO 8601 format',
                ErrorCode.BODY_NOT_SENT,
            );
        }
        
        // Check if expiresAt is in the past
        if (expiresAtDate <= now) {
            this.error(`Expiry timestamp must be greater than present time.`);
            Util.throwCustomError(
                422,
                'Expiry timestamp must be greater than present time.',
                ErrorCode.BODY_NOT_SENT,
            );
        }

        return true
    }

    /**
     * Get connected clients count for passphrases
     * @params networkId - Network ID
     * @param passphraseIds - Array of passphrase IDs
     * @returns Map of passphrase ID to connected clients count
     */
    private async getConnectedClientsCount(networkId: number, passphraseIds: number[]): Promise<Map<number, number>> {
        try {
            if (!passphraseIds || passphraseIds.length === 0) {
                return new Map();
            }

            const connectedClientsQuery = `
                select 
                    (mpsk_metadata->>'psk_id')::int as "passphraseId", count(*) as "connectedCount"
                from device_realtime_clients_new 
                where network_id = $1 
                    and userdevice_status = 'connected'
                    and (mpsk_metadata->>'psk_id')::int = ANY($2::int[])
                group by mpsk_metadata->>'psk_id'
            `;

            const results: any = await this.tmDataSource.execute(connectedClientsQuery, [networkId, passphraseIds]);

            const clientCountMap = new Map<number, number>();
            results.forEach((row: any) => {
                clientCountMap.set(row?.passphraseId, parseInt(row?.connectedCount) || 0);
            });

            return clientCountMap;
        } catch (error: any) {
            this.error(`getConnectedClientsCount: Error: ${error.message}`);
            return new Map();
        }
    }

    /**
     * Internal method to create PAN - contains core creation logic after validation
     * Used by both createPan and importPanList
     */
    private async createPanInternal(
        networkId: number,
        ssid: string,
        requestData: Pan,
        authToken: string
    ): Promise<any> {
        const tmTx = await this.tmDataSourceMaster.beginTransaction({});
        const txOptions = {transaction: tmTx};
        let tmPanCreated = false;
        let panId: number | null = null;

        try {
            // Prepare data with null for optional fields if not provided
            const panData = {
                pan: requestData?.pan,
                orgId: requestData?.orgId,
                networkId: networkId,
                enabled: requestData?.enabled ?? true,
                name: requestData?.name && requestData?.name.length > 0 ? requestData.name  : null,
                email: requestData?.email && requestData?.email.length > 0 ? requestData.email  : null,
                phoneNumber: requestData?.phoneNumber && requestData?.phoneNumber.length > 0 ? requestData.phoneNumber  : null,
                unitName: requestData?.unitName && requestData?.unitName.length > 0 ? requestData.unitName  : null,
                friendlyName: requestData?.friendlyName && requestData?.friendlyName.length > 0 ? requestData.friendlyName  : null,
                vlan: requestData.vlan,
                uploadRate: requestData?.uploadRate ?? null,
                downloadRate: requestData?.downloadRate ?? null,
                expiresAt: requestData?.expiresAt ?? null
            };

            this.info(`PAN data prepared: ${JSON.stringify(panData)}`);

            let panResult: any = null;

            // Create PAN entry in the TM database
            const panInsertQuery = `
                INSERT INTO pan (
                    pan, 
                    org_id, 
                    network_id,
                    enabled, 
                    name, 
                    email, 
                    phone_number, 
                    unit_name, 
                    friendly_name, 
                    vlan, 
                    upload_rate, 
                    download_rate, 
                    expires_at,
                    created_at,
                    updated_at
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW(), NOW()
                ) RETURNING *
            `;

            panResult = await this.tmDataSourceMaster.execute(panInsertQuery, [
                panData.pan,
                panData.orgId,
                panData.networkId,
                panData.enabled,
                panData.name,
                panData.email,
                panData.phoneNumber,
                panData.unitName,
                panData.friendlyName,
                panData.vlan,
                panData.uploadRate,
                panData.downloadRate,
                panData.expiresAt
            ], txOptions);

            this.info(`PAN create transaction started successfully in Telemetry Database: ${JSON.stringify(panResult[0])}`);
            panId = panResult[0].pan_id;
            
            // Insert passphrases using bulk insert
            if (requestData?.passphrases && requestData?.passphrases.length > 0) {
                // Build bulk insert query with multiple VALUE rows
                this.info(`Inserting ${requestData.passphrases.length} passphrase(s) for PAN ${panId}`);
                const valuesClauses: string[] = [];
                const values: any[] = [];
                let paramIndex = 1;

                requestData.passphrases.forEach((passphrase) => {
                    valuesClauses.push(`($${paramIndex++}, $${paramIndex++}, NOW(), NOW())`);
                    values.push(panId, passphrase.value);
                });

                const bulkInsertQuery = `
                    INSERT INTO pan_passphrases (
                        pan_id,
                        passphrase,
                        created_at,
                        updated_at
                    ) VALUES ${valuesClauses.join(', ')}
                        returning *
                `;

                let passphrases = await this.tmDataSourceMaster.execute(bulkInsertQuery, values, txOptions);
                
                await tmTx.commit();
                tmPanCreated = true;

                this.info(`PAN Passphrases created successfully in Telemetry Database: ${JSON.stringify(panResult[0])}`);
                this.info(`Passphrases inserted: ${JSON.stringify(passphrases)}`);
                this.info(`${requestData.passphrases.length} passphrase(s) added for PAN using bulk insert`);

                // Send passphrases to MPSK service via Kafka

                // Build entry_list with full passphrase objects
                const entryList = passphrases.map((p: any) => ({
                    psk: p.passphrase,
                    created: p.created_at,
                    expires: panData.expiresAt || null,
                    enabled: panData.enabled,
                    vlan_id: panData.vlan,
                    ratelimit_tx: panData.uploadRate || null,
                    ratelimit_rx: panData.downloadRate || null,
                    user_id: panData.friendlyName || null,
                    psk_id: p.passphrase_id,
                    pan_id: panId,
                }));
                
                const mpskPayload = {
                    db_name: `network_${networkId}`,
                    auth_token: authToken,
                    ssids: [ssid],
                    entry_list: entryList,
                };

                this.info(`Sending ${entryList.length} passphrases to MPSK service for PAN ${panId}`);
                const mpskResponse = await this.mpskAPI.addPassphrases(mpskPayload);

                if (mpskResponse.success) {
                    this.info(`MPSK service success response: ${JSON.stringify(mpskResponse)}`);
                } else {
                    this.info(`MPSK service returned partial success | Response: ${JSON.stringify(mpskResponse)}`);

                    // If there are failed entries, revert only those specific passphrases
                    if (mpskResponse.failed_entry_list && mpskResponse.failed_entry_list.length > 0) {
                        const failedPassphrases = mpskResponse.failed_entry_list.map((f: any) => f.entry);
                        
                        this.warn(`Reverting failed passphrases from database: ${failedPassphrases.join(', ')}`);
                        
                        // Delete only the failed passphrases from the database
                        const deleteFailedQuery = `
                            DELETE FROM pan_passphrases 
                            WHERE pan_id = $1 AND passphrase = ANY($2::text[])
                        `;
                        
                        await this.tmDataSourceMaster.execute(deleteFailedQuery, [
                            panId,
                            failedPassphrases
                        ]);
                        
                        this.info(`Reverted ${failedPassphrases.length} failed passphrases from database`);
                    }
                }
            } else {
                this.info(`No passphrases provided for PAN ${panId}, skipping passphrase insertion`);
                await tmTx.commit();
                tmPanCreated = true;
            }

            
            // Insert same PAN data into nwDataSource
            const panInsertQueryNw = `
                INSERT INTO pan (
                    pan_id,
                    org_id, 
                    network_id,
                    enabled, 
                    vlan, 
                    expires_at,
                    created_at,
                    updated_at
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8
                ) RETURNING *
            `;

            const nwPanResult = await this.infraDataSourceMaster.execute(panInsertQueryNw, [
                panId,
                panResult[0].org_id,
                panResult[0].network_id,
                panResult[0].enabled,
                panResult[0].vlan,
                panResult[0].expires_at,
                panResult[0].created_at,
                panResult[0].updated_at
            ]);

            this.info(`PAN created successfully in Network Database: ${JSON.stringify(nwPanResult[0])}`);
            
            // Return success result
            const result = {
                panId: panId,
                pan: panResult[0].pan,
                orgId: panResult[0].org_id,
                networkId: panResult[0].network_id,
                enabled: panResult[0].enabled,
                name: panResult[0].name ?? null,
                email: panResult[0].email ?? null,
                phoneNumber: panResult[0].phone_number ?? null,
                unitName: panResult[0].unit_name ?? null,
                friendlyName: panResult[0].friendly_name ?? null,
                vlan: panResult[0].vlan,
                uploadRate: panResult[0].upload_rate ?? null,
                downloadRate: panResult[0].download_rate ?? null,
                expiresAt: panResult[0].expires_at ?? null,
                createdAt: panResult[0].created_at,
                updatedAt: panResult[0].updated_at ?? null
            };

            return result;
        }
        catch (nwError: any) {
                this.error(`Failed to create PAN in Network Database, rolling back TM PAN: ${nwError.message}`);
                
                // Rollback: Delete PAN from TM database and MPSK service
                if (tmPanCreated) {
                    try {
                        await this.tmDataSourceMaster.execute(
                            `DELETE FROM pan WHERE pan_id = $1`,
                            [panId]
                        );
                        this.info(`Rolled back PAN from Telemetry Database`);

                        if(requestData?.passphrases && requestData?.passphrases.length > 0) {
                            await this.tmDataSourceMaster.execute(
                                `DELETE FROM pan_passphrases WHERE pan_id = $1`,
                                [panId]
                            );
                            this.info(`Rolled back passphrases from Telemetry Database`);
                        

                            // Rollback MPSK passphrases if they were added earlier
                            try {
                                // Get all passphrases that were originally sent to MPSK
                                const passphraseList = requestData.passphrases.map((p: any) => p.value);
                                
                                const mpskDeletePayload = {
                                    db_name: `network_${networkId}`,
                                    entry_list: passphraseList,
                                };
                                
                                const mpskDeleteResult = await this.mpskAPI.deletePassphrases(mpskDeletePayload);
                                if (mpskDeleteResult.success) {
                                    this.info(`Successfully rolled back MPSK passphrases for network ${networkId}`);
                                } else {
                                    this.info(`MPSK rollback partially failed for network ${networkId}: ${mpskDeleteResult.message}`);
                                }
                            } catch (mpskRollbackError: any) {
                                this.error(`Failed to rollback MPSK passphrases for network ${networkId}: ${mpskRollbackError.message}`);
                                // Don't fail the entire rollback if MPSK cleanup fails - log and continue
                            }
                        }

                    } catch (rollbackError: any) {
                        this.error(`Failed to rollback PAN from TM database: ${rollbackError.message}`);
                    }
                }
                
                throw nwError;
            }
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.MANAGE] }
    })
    @post('/access/network/{id}/pan', {
        responses: {
            '200': {
                description: 'Pan created successfully',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                panId: {type: 'number'},
                                pan: {type: 'string'},
                                orgId: {type: 'number'},
                                networkId: {type: 'number'},
                                enabled: {type: 'boolean'},
                                name: {type: 'string'},
                                email: {type: 'string'},
                                phoneNumber: {type: 'string'},
                                unitName: {type: 'string'},
                                friendlyName: {type: 'string'},
                                vlan: {type: 'number'},
                                uploadRate: {type: 'number'},
                                downloadRate: {type: 'number'},
                                expiresAt: {type: 'string'},
                                createdAt: {type: 'string'},
                                updatedAt: {type: 'string'}
                            }
                        }
                    }
                }
            },
        },
        summary: "Create a new PAN (Private Area Network)",
        description: `Creates a new PAN entry with associated passphrases for a Personal Area Network.

**Purpose:**
- Creates a PAN with up to 10 passphrases for wireless access control
- Syncs passphrases with MPSK (Multiple Pre-Shared Key) service

**Key Validations:**
- Organization must exist and user must have access
- Network must be of type \`PERSONAL_AREA_NETWORK\` and belong to the specified organization
- Network must have VLAN ranges configured
- Maximum 1000 PANs allowed per network
- VLAN must fall within network's allowed VLAN ranges
- When provided, each passphrase must be 8-63 characters and unique within the network
- Maximum 10 passphrases per PAN (when provided)
- If \`expiresAt\` provided, must be a future date in ISO 8601 format

**Required Fields:**
- \`pan\` - PAN identifier string
- \`orgId\` - Organization ID
- \`vlan\` - VLAN number within allowed network ranges
- \`enabled\` - Enable/disable flag

**Request Body:**
- \`pan\` (required) - PAN identifier
- \`orgId\` (required) - Organization ID
- \`vlan\` (required) - VLAN number
- \`enabled\` (required) - Enable/disable PAN
- \`passphrases\` (optional) - Array with \`value\` field (8-63 chars each, max 10 items when provided)
- \`name\`, \`email\`, \`phoneNumber\`, \`unitName\`, \`friendlyName\` (optional) - Metadata fields
- \`uploadRate\`, \`downloadRate\` (optional) - Bandwidth limits in Mbps
- \`expiresAt\` (optional) - Expiration timestamp in ISO 8601 format (UTC)

**Response:**
- Returns created PAN object with all fields including \`panId\`, timestamps, and metadata

**Behavior:**
- Creates PAN in both Telemetry and Network databases atomically
- Registers passphrases with MPSK service for wireless authentication (when provided)
- Auto-populates \`createdAt\` and \`updatedAt\` timestamps
- Rolls back all changes if any step fails (database or MPSK service)

**Error Responses:**
- \`400\` - Invalid request body, VLAN out of range, or validation failure
- \`403\` - User does not have access to organization
- \`404\` - Network or organization not found
- \`422\` - Invalid passphrase format, duplicate passphrase, expiry date in past, or limit exceeded
- \`500\` - Internal server error or MPSK service failure`,
    })
    @tags("APIs")
    async createPan(
        @param(networkIdPath) id: number,
        @requestBody(createPanRequestBodySpec) requestData: Pan,
    ): Promise<any> {
        try {
            this.info(`Creating PAN for network id: ${id}`);

            // Validate passphrases
            this.validatePassphrases(requestData?.passphrases);

            // Validate organization access
            const orgId = requestData.orgId;

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true } });
            if (!orgRes) {
                this.error(`getOrgList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const orgIdNw: any = await this.infraDataSource.execute(`SELECT org_id as "orgId", configuration FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            if (orgIdNw?.[0]?.orgId != orgId) {
                this.error(`createPan: Network ID: ${id} does not belong to Org ID: ${orgId}`)
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION,
                )
            }

            const panCount = await this.tmDataSourceMaster.execute(`SELECT COUNT(*) as count FROM pan WHERE network_id = $1 and is_active = true`, [id]);
            this.info(`Current PAN count: ${Number(panCount?.[0]?.count)}`)
            if(Number(panCount?.[0]?.count) >= 1000) {
                this.error(`createPan: Network ID: ${id} has reached maximum PAN limit of 1000`)
                Util.throwCustomError(
                    422,
                    ErrorMessage.PAN_LIMIT_EXCEEDED,
                    ErrorCode.PAN_LIMIT_EXCEEDED,
                )
            }

            await this.orgUtil.verifyParent(orgId);

            const {configuration} = orgIdNw?.[0];
            const ssid = configuration?.wireless?.ssid
            const authToken = configuration?.wireless?.mpskAuthToken

            // Check if Network has VLAN ranges configured
            const vlanRanges = configuration?.general?.dynamicVlan;
            if (!Array.isArray(vlanRanges) || vlanRanges.length === 0) {
                throw new Error('No VLAN ranges found for the Network, please configure VLAN ranges before adding PAN.');
            }

            // Check if Expires At should not be less than now()
            if (requestData.expiresAt) {
                this.expiryDateValidation(requestData.expiresAt);
            }

            // Validate maximum passphrases limit
            if (requestData?.passphrases && requestData.passphrases.length > 10) {
                this.error(`Maximum 10 passphrases allowed per PAN, received ${requestData.passphrases.length}`);
                Util.throwCustomError(
                    422,
                    ErrorMessage.PASSPHRASE_LIMIT_EXCEEDED,
                    ErrorCode.PASSPHRASE_LIMIT_EXCEEDED,
                )
            }

            // Check if any passphrase already exists for this network before creating PAN
            if (requestData?.passphrases && requestData?.passphrases.length > 0) {
                const passphraseValues = requestData.passphrases.map(p => p.value);
                const passphraseExists = await this.checkPassphraseExists(id, passphraseValues);
                
                if (passphraseExists) {
                    this.error(`Duplicate passphrase(s) found for network ${id}`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.PASSPHRASE_ALREADY_EXISTS,
                        ErrorCode.PASSPHRASE_ALREADY_EXISTS,
                    )
                }
            }

            // Validate VLAN is in the allowed ranges for the network
            const isVlanValid = this.vlanValidation(requestData.vlan, vlanRanges);
            if (!isVlanValid) {
                this.error(`VLAN ${requestData.vlan} is not within allowed ranges for network ${id}`);
                Util.throwCustomError(
                    422,
                    ErrorMessage.VLAN_NOT_IN_RANGE,
                    ErrorCode.VLAN_NOT_IN_RANGE,
                )
            }

            // Call internal method to create PAN
            return await this.createPanInternal(id, ssid, requestData, authToken);

        }
        catch (error: any) {
            this.error(`createPan: Error: `, error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.VIEW] }
    })
    @get('/access/network/{id}/pan', {
        responses: {
            '200': {
                description: 'Get all PANs for a network with pagination',
                content: {
                    'application/json': {
                        schema: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    panId: {type: 'number'},
                                    pan: {type: 'string'},
                                    orgId: {type: 'number'},
                                    networkId: {type: 'number'},
                                    enabled: {type: 'boolean'},
                                    expiresAt: {type: 'string'},
                                    status: {type: 'string'},
                                    name: {type: 'string'},
                                    email: {type: 'string'},
                                    phoneNumber: {type: 'string'},
                                    friendlyName: {type: 'string'},
                                    unitName: {type: 'string'},
                                    uploadRate: {type: 'number'},
                                    downloadRate: {type: 'number'},
                                    lastLogin: {type: 'string'},
                                    passphrases: {type: 'object',
                                        properties: {
                                            id: {type: 'number'},
                                            value: {type: 'string'},
                                            createdAt: {type: 'string'},
                                            lastUsed: {type: 'string'},
                                            connectedClients: {type: 'number'}
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            },
        },
        summary: "List all PANs for a network with filtering and pagination",
        description: `Retrieves a paginated list of PANs for a Personal Area Network with optional filtering, searching, and column selection.

**Purpose:**
- Lists all active PANs for a network with flexible filtering and sorting
- Supports selective column retrieval to optimize response payload
- Includes real-time connected client counts for passphrases

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- User must have access to the organization owning the network

**Path Parameters:**
- \`id\` - Network ID to retrieve PANs for

**Query Parameters:**
- \`limit\` - Maximum number of results to return (default: \`10\`)
- \`offset\` - Number of results to skip for pagination (default: \`0\`)
- \`includePassphrases\` - Include passphrase details in response (default: \`false\`)
- \`filter\` - Filter PANs by status: \`All\`, \`Active\`, \`Disabled\`, \`Expired\` (default: \`All\`)
- \`search\` - Search term for filtering PANs (searches across relevant columns)
- \`columns\` - Comma-separated list of columns to include in response
- \`orderBy\` - Field to sort by (e.g., \`Pan\`, \`Name\`, \`VLAN\`, \`Status\`, \`Expires At\`)
- \`order\` - Sort order: \`ASC\` or \`DESC\` (default: \`ASC\`)

**Response:**
- Returns array of PAN objects with requested columns
- Each PAN includes computed \`status\` field: \`active\`, \`disabled\`, or \`expired\`
- When \`includePassphrases=true\` or \`Passphrase\` column requested, includes passphrase array with \`id\`, \`value\`, \`createdAt\`, \`lastUsed\`, and \`connectedClients\`

**Auto-populated Fields:**
- \`status\` - Computed based on \`enabled\` flag and \`expiresAt\` timestamp
- \`connectedClients\` - Real-time count from \`device_realtime_clients_new\` table

**Behavior:**
- Returns only active PANs (\`is_active = true\`)
- Status computed as: \`disabled\` if not enabled, \`expired\` if past expiry, otherwise \`active\`
- Search functionality filters across searchable columns based on \`columns\` parameter
- Connected clients counted from real-time clients table for each passphrase
- Supports dynamic column selection for optimized payloads

**Error Responses:**
- \`403\` - User does not have access to the organization
- \`404\` - Network not found or not a Personal Area Network
- \`500\` - Internal server error`,
    })
    @tags("APIs")
    async getPanList(
        @param(networkIdPath) id: number,
        @param(limitQueryParam) limit: number,
        @param(offsetQueryParam) offset: number,
        @param(includePassphrasesQuery) includePassphrases: boolean,
        @param(panListFilter) filter: string,
        @param(searchQueryParam) search: string,
        @param(panListColumnsQueryParam) columns: string,
        @param(panListOrderByQueryParam) orderBy: string,
        @param(orderQueryParam) order: string,
    ): Promise<any> {
        try {

            limit = limit ?? limitQueryParam.schema.default;
            offset = offset ?? offsetQueryParam.schema.default;
            includePassphrases = includePassphrases ?? includePassphrasesQuery.schema.default;
            filter = filter ?? panListFilter.default;
            filter = filter == 'All' ? '' : filter
            order = order ?? 'ASC'

            // Verify Organization access
            const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId" FROM "Network" WHERE network_id = $1 AND is_active = true  AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            
            if (!nwRes || nwRes.length === 0) {
                this.error(`getPanList: Network ID: ${id} not found or inactive`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND,
                )
            }
            
            const orgId = nwRes?.[0]?.orgId;
            await this.orgUtil.verifyParent(orgId);

            // Parse columns parameter
            // Default columns to always include
            let selectedColumns = [...defaultColumns];
            const requestedColumns = columns ? columns.split(',').map(col => col.trim()) : [];


            // Parse and add requested columns
            if (columns && columns.trim().length > 0) {
                requestedColumns.forEach(col => {
                    if (columnMapping[col] && !selectedColumns.includes(columnMapping[col])) {
                        selectedColumns.push(columnMapping[col]);
                    }
                });
            }

            const selectClause = selectedColumns.join(',\n');

            // Determine which columns are selected for search
            let searchableFields: string[] = [];
            if (columns && columns.trim().length > 0) {
                requestedColumns.forEach(col => {
                    if (searchableColumnMapping[col]) {
                        const mappedField = searchableColumnMapping[col];
                        // Special handling for Contact - search both name and email
                        if (col === 'Contact') {
                            searchableFields.push('name');
                            searchableFields.push('email');
                        } else {
                            searchableFields.push(mappedField);
                        }
                    }
                });
            }

            // Determine orderBy column
            let orderByColumn = ''
            
            if (orderBy && orderBy.trim().length > 0) {
                // Check if orderBy column is in the requested columns
                if (columns && columns.trim().length > 0) {
                    if (requestedColumns.includes(orderBy) && orderByColumnMapping[orderBy]) {
                        orderByColumn = orderBy;
                    }
                }
            }
                      
            let whereClauseSet:Set<string> = new Set([])

            // Search Query
            if(search && search.length > 0 && searchableFields.length > 0) {
                const searchConditions = searchableFields.map(field => `${field} ilike '%${search}%'`).join(' or ');
                whereClauseSet.add(`(${searchConditions})`)
            }
            // PAN List Filter
            if (filter == 'Active') {
                whereClauseSet.add(`status = 'active'`)
            } else if (filter == 'Disabled') {
                whereClauseSet.add(`status = 'disabled'`)
            } else if (filter == 'Expired') {
                whereClauseSet.add(`status = 'expired'`)
            }


            let whereClause = whereClauseSet.size > 0 ? `where ${Array.from(whereClauseSet).join(' and \n')}` : ''
            let orderByClause = buildOrderByFromMapping(orderByColumn, order, 'panId');
            const panQuery = `
                WITH pan_list AS (
                    SELECT 
                        ${selectClause}
                    FROM pan p
                    WHERE p.network_id = $1 AND p.is_active = true
                )
                SELECT *
                FROM pan_list
                ${whereClause}
                ${orderByClause}
                LIMIT $2 OFFSET $3;
            `;

            const panList: any = await this.tmDataSource.execute(panQuery, [id, limit, offset]);

            // Get passphrases for each PAN if includePassphrases is true
            if ((requestedColumns.includes('Passphrase') || includePassphrases) && panList && panList.length > 0) {
                const panIds = panList.map((pan: any) => pan.panId);
                const passphraseQuery = `
                    SELECT 
                        passphrase_id as "id",
                        pan_id as "panId",
                        passphrase as "value",
                        created_at as "createdAt",
                        last_used_at as "lastUsed"
                    FROM pan_passphrases
                    WHERE pan_id = ANY($1::int[]) and is_active = true
                    ORDER BY created_at DESC nulls last
                `;

                const passphrases: any = await this.tmDataSource.execute(passphraseQuery, [panIds]);

                // Get connected clients count for all passphrases
                const passphraseIds = passphrases.map((pp: any) => pp.id);
                const clientCountMap = await this.getConnectedClientsCount(id, passphraseIds);

                // Map passphrases to their respective PANs
                panList.forEach((pan: any) => {
                    pan.passphrases = passphrases
                        .filter((pp: any) => pp.panId === pan.panId)
                        .map((pp: any) => ({
                            id: pp.id,
                            value: pp.value,
                            createdAt: pp.createdAt,
                            lastUsed: pp.lastUsed,
                            connectedClients: clientCountMap.get(pp.id) || 0
                        }));
                });
            }            

            return panList;

        } catch (error: any) {
            this.error(`getPanList: Error: `, error);
            Util.throwInternalError(error);
        }
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.DELETE] }
    })
    @del('/access/network/{id}/pan/{panId}', {
        responses: {
            '204': {
                description: 'PAN deleted successfully',
            },
        },
        summary: "Delete a PAN and its associated resources",
        description: `Soft-deletes a PAN entry, removes passphrases from MPSK service, and disconnects active clients.

**Purpose:**
- Soft-deletes PAN by setting \`is_active\` to \`false\` in both Telemetry and Network databases
- Removes passphrases from MPSK service to prevent new authentications
- Triggers disconnection of all clients currently connected with this PAN

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- PAN must exist, belong to the specified network, and be active
- User must have access to the organization owning the network

**Path Parameters:**
- \`id\` - Network ID containing the PAN
- \`panId\` - PAN ID to delete

**Response:**
- Returns HTTP 204 (No Content) on successful deletion

**Behavior:**
- Retrieves all passphrases before deletion for MPSK cleanup
- Soft-deletes PAN in Network database first (sets \`is_active = false\`)
- Soft-deletes PAN in Telemetry database within transaction
- Soft-deletes all associated passphrases (sets \`is_active = false\`)
- Commits transaction before external operations
- Removes passphrases from MPSK service (continues even if some deletions fail)
- Triggers client disconnection command for all devices using this PAN's passphrases
- Rolls back Network database changes if Telemetry deletion fails

**Error Responses:**
- \`403\` - User does not have access to the organization
- \`404\` - Network or PAN not found
- \`500\` - Internal server error or rollback failure`,
    })
    @tags("APIs")
    async deletePan(
        @param(networkIdPath) id: number,
        @param(panIdPath) panId: number,
    ): Promise<void> {
        const tmTx = await this.tmDataSourceMaster.beginTransaction({});
        const txOptions = {transaction: tmTx};
        let nwPanDelete = false
        try {
            this.info(`Deleting PAN ${panId} for network id: ${id}`);

            // Verify Organization access
            const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId" FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            
            if (!nwRes || nwRes.length === 0) {
                this.error(`deletePan: Network ID: ${id} not found or inactive`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND,
                )
            }
            
            const {orgId} = nwRes?.[0]
            await this.orgUtil.verifyParent(orgId);

            // Check if PAN exists and belongs to the network
            const panCheckQuery = `
                SELECT pan_id, network_id, org_id
                FROM pan
                WHERE pan_id = $1 AND network_id = $2 AND is_active = true
            `;

            const panCheck: any = await this.tmDataSource.execute(panCheckQuery, [panId, id]);

            if (!panCheck || panCheck.length === 0) {
                this.error(`deletePan: PAN ID: ${panId} not found for network ${id}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.PAN_NOT_FOUND,
                    ErrorCode.PAN_NOT_FOUND,
                )
            }

            // Get passphrases before deleting from database (for MPSK cleanup)
            const getPassphrasesQuery = `
                SELECT passphrase
                FROM pan_passphrases
                WHERE pan_id = $1 AND is_active = true
            `;
            
            const passphraseResults: any = await this.tmDataSource.execute(getPassphrasesQuery, [panId]);
            const passphraseList = passphraseResults.map((p: any) => p.passphrase);

            // Soft delete PAN - set is_active to false and update updated_at
            const deletePanQuery = `
                UPDATE pan
                SET is_active = false, updated_at = NOW()
                WHERE pan_id = $1 AND network_id = $2 AND is_active = true
            `;

            // Soft delete PAN from nwDataSource
            await this.infraDataSourceMaster.execute(deletePanQuery, [panId, id]);
            this.info(`PAN ${panId} marked as inactive in Network Database`);
            nwPanDelete = true

            // Soft delete PAN from tmDataSource
            await this.tmDataSourceMaster.execute(deletePanQuery, [panId, id], txOptions);
            this.info(`PAN ${panId} marked as inactive in Telemetry Database`);

            // Soft delete associated passphrases if exists - set is_active to false and update updated_at
            if(passphraseList.length > 0) {
                const deletePassphrasesQuery = `
                    UPDATE pan_passphrases
                    SET is_active = false, updated_at = NOW()
                    WHERE pan_id = $1 AND is_active = true
                `;
                
                await this.tmDataSourceMaster.execute(deletePassphrasesQuery, [panId], txOptions);
                this.info(`Passphrases for PAN ${panId} marked as inactive in Telemetry Database`);
            }

            await tmTx.commit();

            // Delete passphrases from MPSK service
            if (passphraseList.length > 0) {
                try {
                    const mpskDeletePayload = {
                        db_name: `network_${id}`,
                        entry_list: passphraseList,
                    };

                    this.info(`Deleting ${passphraseList.length} passphrases from MPSK service for PAN ${panId}`);
                    const mpskDeleteResult = await this.mpskAPI.deletePassphrases(mpskDeletePayload);

                    if (mpskDeleteResult.success) {
                        this.info(`Successfully deleted passphrases from MPSK service for PAN ${panId}`);
                    } else {
                        this.warn(`MPSK deletion partially failed for PAN ${panId}: ${JSON.stringify(mpskDeleteResult)}`);
                    }
                } catch (mpskError: any) {
                    this.error(`Failed to delete passphrases from MPSK service for PAN ${panId}: ${mpskError.message}`);
                    // Continue with deletion - don't fail the entire operation if MPSK cleanup fails
                }
            }

            // Disconnect Clients Connected with PAN
            this.apCommandsService.disconnectClientForPAN(id, panId, null, this.currentUser.email, this.currentUser.userName);

        } catch (error: any) {
            this.error(`deletePan: Error: `, error);
            await tmTx.rollback();
            
            // Rollback network database if it was already deleted
            if(nwPanDelete) {
                this.warn(`Rolling back Network database changes for PAN ${panId}`);
                try {
                    // Restore PAN in network database
                    const restorePanQuery = `
                        UPDATE pan
                        SET is_active = true, updated_at = NOW()
                        WHERE pan_id = $1 AND network_id = $2
                    `;
                    await this.infraDataSourceMaster.execute(restorePanQuery, [panId, id]);
                    this.info(`PAN ${panId} restored in Network database`);
                } catch (rollbackError: any) {
                    this.error(`Failed to rollback Network database changes for PAN ${panId}: ${rollbackError.message}`);
                }
            }
            
            Util.throwInternalError(error);
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.VIEW] }
    })
    @get('/access/network/{id}/pan/{panId}', {
        responses: {
            '200': {
                description: 'Get a specific PAN by ID',
                content: {
                    'application/json': {
                        schema: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    panId: {type: 'number'},
                                    pan: {type: 'string'},
                                    orgId: {type: 'number'},
                                    networkId: {type: 'number'},
                                    enabled: {type: 'boolean'},
                                    expiresAt: {type: 'string'},
                                    status: {type: 'string'},
                                    name: {type: 'string'},
                                    email: {type: 'string'},
                                    phoneNumber: {type: 'string'},
                                    friendlyName: {type: 'string'},
                                    unitName: {type: 'string'},
                                    uploadRate: {type: 'number'},
                                    downloadRate: {type: 'number'},
                                    lastLogin: {type: 'string'},
                                    passphrases: {type: 'object',
                                        properties: {
                                            id: {type: 'number'},
                                            value: {type: 'string'},
                                            createdAt: {type: 'string'},
                                            lastUsed: {type: 'string'},
                                            connectedClients: {type: 'number'},
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            },
        },
        summary: "Retrieve a specific PAN by ID with optional passphrases",
        description: `Retrieves detailed information for a single PAN including metadata, status, and optionally passphrases.

**Purpose:**
- Fetches complete details for a specific PAN
- Includes real-time status computation
- Optionally includes passphrase details with connected client counts

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- PAN must exist, belong to the specified network, and be active
- User must have access to the organization owning the network

**Path Parameters:**
- \`id\` - Network ID containing the PAN
- \`panId\` - PAN ID to retrieve

**Query Parameters:**
- \`includePassphrases\` - Include passphrase details in response (default: \`false\`)

**Response:**
- Returns single PAN object with all fields
- Includes computed \`status\` field: \`active\`, \`disabled\`, or \`expired\`
- When \`includePassphrases=true\`, includes array of passphrases with \`id\`, \`value\`, \`createdAt\`, \`lastUsed\`, and \`connectedClients\`

**Auto-populated Fields:**
- \`status\` - Computed as \`disabled\` if not enabled, \`expired\` if past expiry date, otherwise \`active\`
- \`connectedClients\` - Real-time count of devices connected using each passphrase

**Behavior:**
- Returns only if PAN is active (\`is_active = true\`)
- Computes status based on \`enabled\` flag and \`expiresAt\` timestamp
- When passphrases requested, fetches connected client counts from real-time table
- Returns \`null\` values for optional fields if not set

**Error Responses:**
- \`403\` - User does not have access to the organization
- \`404\` - Network or PAN not found
- \`500\` - Internal server error`,
    })
    @tags("APIs")
    async getPanById(
        @param(networkIdPath) id: number,
        @param(panIdPath) panId: number,
        @param(includePassphrasesQuery) includePassphrases: boolean,
    ): Promise<any> {
        try {
            this.info(`Getting PAN ${panId} for network id: ${id}`);

            includePassphrases = includePassphrases ?? includePassphrasesQuery.schema.default;

            // Verify Organization access
            const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId" FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            
            if (!nwRes || nwRes.length === 0) {
                this.error(`getPanById: Network ID: ${id} not found or inactive`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND,
                )
            }

            const orgId = nwRes?.[0]?.orgId;
            await this.orgUtil.verifyParent(orgId);

            // Query to get PAN details
            const panQuery = `
                SELECT 
                    p.pan_id AS "panId",
                    p.pan,
                    p.org_id AS "orgId",
                    p.network_id AS "networkId",
                    p.enabled,
                    p.name,
                    p.email,
                    p.phone_number AS "phoneNumber",
                    p.unit_name AS "unitName",
                    p.friendly_name AS "friendlyName",
                    p.vlan,
                    p.upload_rate AS "uploadRate",
                    p.download_rate AS "downloadRate",
                    p.expires_at AS "expiresAt",
                    CASE 
                        WHEN p.enabled = false THEN 'disabled'
                        WHEN p.enabled = true 
                            AND (p.expires_at IS NULL OR NOW() < p.expires_at) THEN 'active'
                        ELSE 'expired'
                    END AS "status",
                    p.last_login AS "lastLogin",
                    p.created_at AS "createdAt",
                    p.updated_at AS "updatedAt"
                FROM pan p
                WHERE p.pan_id = $1 
                    AND p.network_id = $2 
                    AND p.is_active = true
            `;

            const panResult: any = await this.tmDataSource.execute(panQuery, [panId, id]);

            if (!panResult || panResult.length === 0) {
                this.error(`getPanById: PAN ID: ${panId} not found for network ${id}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.PAN_NOT_FOUND,
                    ErrorCode.PAN_NOT_FOUND,
                )
            }

            const pan = panResult[0];

            // Get passphrases if requested
            if (includePassphrases) {
                const passphraseQuery = `
                    SELECT 
                        passphrase_id as "id",
                        passphrase as "value",
                        created_at as "createdAt",
                        last_used_at as "lastUsed"
                    FROM pan_passphrases
                    WHERE pan_id = $1 AND is_active = true
                    ORDER BY created_at desc nulls last
                `;

                const passphrases: any = await this.tmDataSource.execute(passphraseQuery, [panId]);
                const passphraseIds = passphrases.map((pp: any) => pp.id);
                const clientCountMap = await this.getConnectedClientsCount(id, passphraseIds);

                pan.passphrases = passphrases.map((pp: any) => ({
                    id: pp.id,
                    value: pp.value,
                    createdAt: pp.createdAt,
                    lastUsed: pp.lastUsed,
                    connectedClients: clientCountMap.get(pp.id) || 0
                }));
            }

            return pan;

        } catch (error: any) {
            this.error(`getPanById: Error: `, error);
            Util.throwInternalError(error);
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.VIEW] }
    })
    @get('/access/network/{id}/pan/count', {
        responses: {
            '200': {
                description: 'Get PAN count by status for a network',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                total: {type: 'number'},
                                active: {type: 'number'},
                                disabled: {type: 'number'},
                                expired: {type: 'number'},
                            }
                        }
                    }
                }
            },
        },
        summary: "Get count of PANs grouped by status",
        description: `Retrieves aggregate counts of PANs categorized by their status (total, active, disabled, expired) with optional search filtering.

**Purpose:**
- Provides summary statistics of PAN distribution by status
- Supports search filtering to count matching PANs only
- Useful for dashboard metrics and overview screens

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- User must have access to the organization owning the network

**Path Parameters:**
- \`id\` - Network ID to retrieve PAN counts for

**Query Parameters:**
- \`search\` - Optional search term to filter PANs before counting
- \`columns\` - Comma-separated list of columns to enable search filtering (determines searchable fields)

**Response:**
- Returns object with four count fields:
  - \`total\` - Total number of active PANs (or matching PANs if search applied)
  - \`active\` - Count of enabled PANs that haven't expired
  - \`disabled\` - Count of PANs with \`enabled = false\`
  - \`expired\` - Count of enabled PANs past their \`expiresAt\` date

**Behavior:**
- Counts only active PANs (\`is_active = true\`)
- Status classification:
  - **Active**: \`enabled = true\` AND (\`expiresAt\` is \`NULL\` OR \`expiresAt\` > current time)
  - **Disabled**: \`enabled = false\`
  - **Expired**: \`enabled = true\` AND \`expiresAt\` ≤ current time
- When \`search\` provided, filters PANs based on searchable columns before counting
- Searchable columns determined by \`columns\` parameter (e.g., \`Pan\`, \`Name\`, \`Email\`, \`Phone Number\`, \`Unit Name\`, \`Friendly Name\`)
- Returns zero counts if no PANs match criteria

**Error Responses:**
- \`403\` - User does not have access to the organization
- \`404\` - Network not found or not a Personal Area Network
- \`500\` - Internal server error`,
    })
    @tags("APIs")
    async getPanCount(
        @param(networkIdPath) id: number,
        @param(searchQueryParam) search: string,
        @param(panListColumnsQueryParam) columns: string,
    ): Promise<any> {
        try {
            this.info(`Getting PAN count for network id: ${id}`);

            // Verify Organization access
            const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId" FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            
            if (!nwRes || nwRes.length === 0) {
                this.error(`getPanCount: Network ID: ${id} not found or inactive`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND,
                )
            }
            
            const orgId = nwRes?.[0]?.orgId;
            await this.orgUtil.verifyParent(orgId);

            // Parse columns parameter
            // Default columns to always include
            let selectedColumns = [...defaultCountColumns];
            const requestedColumns = columns ? columns.split(',').map(col => col.trim()) : [];


            // Parse and add requested columns
            if (columns && columns.trim().length > 0) {
                requestedColumns.forEach(col => {
                    if (columnMapping[col] && !selectedColumns.includes(columnMapping[col])) {
                        selectedColumns.push(columnMapping[col]);
                    }
                });
            }

            const selectClause = selectedColumns.join(',\n');

            // Determine which columns are selected for search
            let searchableFields: string[] = [];
            if (columns && columns.trim().length > 0) {
                const requestedColumns = columns.split(',').map(col => col.trim());
                requestedColumns.forEach(col => {
                    if (searchableColumnMapping[col]) {
                        const mappedField = searchableColumnMapping[col];
                        // Special handling for Contact - search both name and email
                        if (col === 'Contact') {
                            searchableFields.push('name');
                            searchableFields.push('email');
                        } else {
                            searchableFields.push(mappedField);
                        }
                    }
                });
            }

            // Handle search logic
            let searchClause = '';
            
            // If search is provided
            if (search && search.length > 0) {
                // If there are searchable fields, proceed with search
                if (searchableFields.length > 0) {
                    const searchConditions = searchableFields.map(field => `${field} ilike '%${search}%'`).join(' or ');
                    searchClause = `WHERE (${searchConditions})`;
                } else {
                    // If there is search but no searchable columns, return zero counts
                    this.info(`Search provided but no searchable columns selected, returning zero counts`);
                    return {
                        total: 0,
                        active: 0,
                        disabled: 0,
                        expired: 0
                    };
                }
            }

            const countQuery = `
                WITH pan_data as (
                    SELECT    
                        ${selectClause}
                    FROM pan p
                    WHERE p.network_id = $1 AND p.is_active = true
                ) 
                SELECT 
                    COUNT(*) AS total,
                    COUNT(*) FILTER (
                        WHERE enabled = true 
                        AND ("expiresAt" IS NULL OR NOW() < "expiresAt")
                    ) AS active,
                    COUNT(*) FILTER (WHERE enabled = false) AS disabled,
                    COUNT(*) FILTER (
                        WHERE enabled = true 
                        AND "expiresAt" IS NOT NULL 
                        AND NOW() >= "expiresAt"
                    ) AS expired
                FROM pan_data
                ${searchClause}
            `

            const countResult: any = await this.tmDataSource.execute(countQuery, [id]);

            const result = {
                total: parseInt(countResult[0].total) || 0,
                active: parseInt(countResult[0].active) || 0,
                disabled: parseInt(countResult[0].disabled) || 0,
                expired: parseInt(countResult[0].expired) || 0
            };

            return result;

        } catch (error: any) {
            this.error(`getPanCount: Error: `, error);
            Util.throwInternalError(error);
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.VIEW] }
    })
    @get('/access/network/{id}/passphrase/{passphraseId}/qrcode', {
        responses: {
            '200': {
                description: 'Generate Wi-Fi QR code for a passphrase',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                qrBase64: {type: 'string'},
                            }
                        }
                    }
                }
            },
        },
        summary: "Generate WiFi QR code for a passphrase",
        description: `Generates a WiFi QR code in base64 PNG format for easy device connection using a specific passphrase.

**Purpose:**
- Generates a standard WiFi QR code for the specified passphrase
- Enables quick device onboarding by scanning the QR code
- Embeds network SSID, passphrase, and security type in QR format

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- Passphrase must exist, be active, and belong to an active PAN in the specified network
- User must have access to the organization owning the network

**Path Parameters:**
- \`id\` - Network ID containing the passphrase
- \`passphraseId\` - Passphrase ID to generate QR code for

**Response:**
- Returns object with \`qrBase64\` field containing base64-encoded PNG image data URL
- QR code format: \`WIFI:T:<security>;S:<SSID>;P:<password>;;\`
- Image dimensions: 300x300 pixels with error correction level M

**Behavior:**
- Retrieves network SSID and security type from network configuration
- Maps security type to QR code format: \`WPA\`, \`WPA2\`, \`WEP\`, or \`nopass\`
- Fetches passphrase value for the specified passphrase ID
- Generates QR code using standard WiFi QR format specification
- Encodes QR code as base64 PNG data URL for direct display or download
- QR code can be scanned by any device supporting WiFi QR connection

**Error Responses:**
- \`403\` - User does not have access to the organization
- \`404\` - Network or passphrase not found
- \`500\` - Internal server error or QR code generation failure`,
    })
    @tags("APIs")
    async getPassphraseQRCode(
        @param(networkIdPath) id: number,
        @param(passphraseIdPath) passphraseId: number,
    ): Promise<any> {
        try {
            this.info(`Generating QR code for passphrase ${passphraseId} in network ${id}`);

            // Verify Organization access
            const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId", configuration FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            
            if (!nwRes || nwRes.length === 0) {
                this.error(`getPassphraseQRCode: Network ID: ${id} not found or inactive`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND,
                )
            }
            
            const {orgId, configuration} = nwRes?.[0];
            const ssid = configuration?.wireless?.ssid
            const securityType = configuration?.securityType;
            this.info(`Network SSID: ${ssid}, Security Type: ${securityType}`);
            await this.orgUtil.verifyParent(orgId);

            // Get passphrase details and associated PAN/network info
            const passphraseQuery = `
                SELECT 
                    pp.passphrase
                FROM pan_passphrases pp
                INNER JOIN pan p ON (p.pan_id = pp.pan_id AND p.is_active = true)
                WHERE pp.passphrase_id = $1 
                    AND p.is_active = true 
                    AND p.network_id = $2
            `;

            const passphraseResult: any = await this.tmDataSource.execute(passphraseQuery, [passphraseId, id]);

            if (!passphraseResult || passphraseResult.length === 0) {
                this.error(`getPassphraseQRCode: Passphrase ID: ${passphraseId} not found for network ${id}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.PAN_NOT_FOUND,
                    ErrorCode.PAN_NOT_FOUND,
                )
            }

            const { passphrase } = passphraseResult[0];

            // Determine security type based on encryption type
            // Common WiFi QR code format: WIFI:T:<encryption>;S:<ssid>;P:<password>;H:<hidden>;;
            let security = (qrPassphraseMapping as any)[securityType] || "WPA" // Default

            // Create WiFi QR code string
            // Format: WIFI:T:<security>;S:<SSID>;P:<password>;H:<hidden>;;
            const wifiString = `WIFI:T:${security};S:${ssid};P:${passphrase};;`;
            this.info(`WiFi QR Code String: ${wifiString}`);

            // Generate QR code as data URL (base64 PNG)
            const qrCodeDataURL = await QRCode.toDataURL(wifiString, {
                errorCorrectionLevel: 'M',
                type: 'image/png',
                width: 300,
                margin: 1
            });

            // Return the QR code as base64 image
            return {
                "qrBase64": qrCodeDataURL,
            };

        } catch (error: any) {
            this.error(`getPassphraseQRCode: Error: `, error);
            Util.throwInternalError(error);
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.VIEW] }
    })
    @get('/access/network/{id}/pan/export', {
        responses: {
            '200': {
                description: 'Export all PANs for a network to CSV',
                content: {
                    'text/csv': {
                        schema: {
                            type: 'string'
                        }
                    }
                }
            },
        },
        summary: "Export PANs to CSV file with optional filtering",
        description: `Exports PANs for a network to CSV format with filtering, searching, and column selection support.

**Purpose:**
- Exports up to 5000 PANs to CSV file for backup, reporting, or analysis
- Supports same filtering and searching options as list endpoint
- Includes passphrase details in export
- Provides downloadable CSV file with proper headers

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- User must have access to the organization owning the network

**Path Parameters:**
- \`id\` - Network ID to export PANs from

**Query Parameters:**
- \`filter\` - Filter PANs by status: \`All\`, \`Active\`, \`Disabled\`, \`Expired\` (default: \`All\`)
- \`search\` - Search term for filtering PANs before export
- \`columns\` - Comma-separated list of columns to include in CSV export
- \`orderBy\` - Field to sort by before export
- \`order\` - Sort order: \`ASC\` or \`DESC\` (default: \`ASC\`)
- \`includePassphrases\` - Include passphrase values in export (default: \`false\`)

**Response:**
- Returns CSV file as downloadable attachment
- Content-Type: \`text/csv; charset=utf-8\`
- Filename format: \`Pan_List_Network_{id}.csv\`
- Includes proper CSV escaping for special characters (commas, quotes, newlines)

**Behavior:**
- Retrieves up to 5000 PANs matching filter criteria
- Always includes passphrase last used timestamps in export
- CSV headers include default fields: \`Pan Id\`, \`Org Id\`, \`Network Id\`
- Additional headers based on \`columns\` parameter
- Passphrase columns format:
  - If \`includePassphrases=true\`: \`Passphrase1\`, \`Passphrase1_LastUsed\`, \`Passphrase2\`, \`Passphrase2_LastUsed\`, etc. (up to 10)
  - If \`includePassphrases=false\`: \`Passphrase1_LastUsed\`, \`Passphrase2_LastUsed\`, etc. (up to 10, values hidden)
- Empty CSV with headers only if no PANs match criteria
- Applies search and filtering before export

**Error Responses:**
- \`403\` - User does not have access to the organization
- \`404\` - Network not found or not a Personal Area Network
- \`500\` - Internal server error`,
    })
    @tags("APIs")
    async exportPanList(
        @param(networkIdPath) id: number,
        @param(panListFilter) filter: string,
        @param(searchQueryParam) search: string,
        @param(panListColumnsQueryParam) columns: string,
        @param(panListOrderByQueryParam) orderBy: string,
        @param(orderQueryParam) order: string,
        @param(includePassphrasesQuery) includePassphrases: boolean,
        @inject(RestBindings.Http.RESPONSE) response: Response,
    ): Promise<any> {
        try {
            this.info(`Exporting PAN list for network id: ${id}`);

            // Call getPanList with 5000 limit to get all records
            const panList = await this.getPanList(
                id,
                5000, // Get 5000 records
                0,
                true, // Always include passphrases for export to populate passphrase columns
                filter,
                search,
                columns,
                orderBy,
                order
            );

            // Parse requested columns for CSV generation
            const requestedColumns = columns && columns.length > 0 ? columns.split(',').map(col => col.trim()).filter(c => c.length > 0) : [];

            // Use the includePassphrases parameter
            includePassphrases = includePassphrases ?? false;

            // Generate CSV
            let csvContent: string;
            if (!panList || panList.length === 0) {
                // Return empty CSV with headers
                const headers = this.buildCsvHeaders(requestedColumns, includePassphrases);
                csvContent = headers + '\n';
            } else {
                csvContent = this.convertToCSV(panList, requestedColumns, includePassphrases);
            }
            
            this.info(`Exported ${panList?.length || 0} PANs to CSV`);
            
            // Set response headers for file download
            const filename = `Pan_List_Network_${id}.csv`;
            
            response.setHeader('Content-Type', 'text/csv; charset=utf-8');
            response.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
            response.status(200).send(csvContent);

        } catch (error: any) {
            this.error(`exportPanList: Error: `, error);
            Util.throwInternalError(error);
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.UPDATE] }
    })
    @patch('/access/network/{id}/pan/{panId}', {
        responses: {
            '200': {
                description: 'PAN updated successfully',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                panId: {type: 'number'},
                                pan: {type: 'string'},
                                orgId: {type: 'number'},
                                networkId: {type: 'number'},
                                enabled: {type: 'boolean'},
                                name: {type: 'string'},
                                email: {type: 'string'},
                                phoneNumber: {type: 'string'},
                                unitName: {type: 'string'},
                                friendlyName: {type: 'string'},
                                vlan: {type: 'number'},
                                uploadRate: {type: 'number'},
                                downloadRate: {type: 'number'},
                                expiresAt: {type: 'string'},
                                createdAt: {type: 'string'},
                                updatedAt: {type: 'string'}
                            }
                        }
                    }
                }
            },
        },
        summary: "Update PAN details with passphrase management",
        description: `Updates existing PAN metadata and passphrases with intelligent change detection and atomic transactions.

**Purpose:**
- Partially updates PAN fields without requiring full object replacement
- Manages passphrases: add, update values, or mark for deletion
- Syncs changes with MPSK service and disconnects affected clients

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- PAN must exist, belong to the specified network, and be active
- User must have access to the organization owning the network
- Only changed fields are updated (no-op if no changes detected)
- VLAN must fall within network's allowed ranges if provided
- Maximum 10 passphrases per PAN
- Each passphrase must be 8-63 characters and unique within the network
- If \`expiresAt\` provided, must be a future date in ISO 8601 format

**Path Parameters:**
- \`id\` - Network ID containing the PAN
- \`panId\` - PAN ID to update

**Request Body (all fields optional):**
- \`pan\` - PAN identifier
- \`vlan\` - VLAN number within allowed network ranges
- \`enabled\` - Enable/disable PAN
- \`name\`, \`email\`, \`phoneNumber\`, \`unitName\`, \`friendlyName\` - Metadata fields
- \`uploadRate\`, \`downloadRate\` - Bandwidth limits in Mbps
- \`expiresAt\` - Expiration timestamp in ISO 8601 format (UTC)
- \`passphrases\` - Array with \`id\` (for existing), \`value\` (for new/update), \`delete\` flag (for removal)

**Response:**
- Returns updated PAN object with all fields including \`panId\`, timestamps, and metadata

**Auto-populated Fields:**
- \`updatedAt\` - Automatically set to current timestamp

**Behavior:**
- Compares request with current database state to detect actual changes
- Only updates fields that differ from current values (no-op optimization)
- Passphrase operations:
  - New passphrases: added to database and MPSK service
  - Updated passphrases: old value removed from MPSK, new value added
  - Deleted passphrases: marked inactive in database, removed from MPSK
  - Leftover passphrases: metadata updated if PAN fields changed
- Updates Telemetry database first within transaction, then Network database
- Commits transaction before MPSK operations
- Syncs all passphrase changes and metadata updates to MPSK service
- Disconnects clients using deleted or updated passphrases
- Rolls back all database changes if any step fails
- Attempts MPSK rollback if database fails after MPSK changes

**Error Responses:**
- \`400\` - Invalid request body, VLAN out of range, expiry date in past, or limits exceeded
- \`403\` - User does not have access to organization
- \`404\` - Network or PAN not found
- \`422\` - Invalid passphrase format, duplicate passphrase, or validation failure
- \`500\` - Internal server error, MPSK service failure, or rollback error`,
    })
    @tags("APIs")
    async updatePan(
        @param(networkIdPath) id: number,
        @param(panIdPath) panId: number,
        @requestBody({
            description: 'Update PAN details',
            required: true,
            content: {
                'application/json': {
                    schema: {
                        type: 'object',
                        properties: {
                            pan: { type: 'string', nullable: false },
                            vlan: { type: 'number', nullable: false },
                            enabled: { type: 'boolean', nullable: false },
                            name: { type: 'string', nullable: true },
                            email: { type: 'string', nullable: true },
                            phoneNumber: { type: 'string', nullable: true },
                            unitName: { type: 'string', nullable: true },
                            friendlyName: { type: 'string', nullable: true },
                            uploadRate: { type: 'number', nullable: true },
                            downloadRate: { type: 'number', nullable: true },
                            expiresAt: { type: 'string', format: 'date-time', nullable: true, description: 'Expiration date-time in ISO 8601 format in UTC' },
                            passphrases: {
                                type: 'array',
                                items: {
                                    type: 'object',
                                    properties: {
                                        id: { type: 'number' },
                                        value: { type: 'string' },
                                        delete: { type: 'boolean' }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })
        updateData: any,
    ): Promise<any> {
        const tmTx = await this.tmDataSourceMaster.beginTransaction({});
        const txOptions = { transaction: tmTx };

        // Declare variables that need to be accessible in catch block
        let tmCommitted = false;
        let nwPanUpdated = false;
        let originalPan: any = null;
        let ssid: string = '';
        
        // Track ONLY specific passphrase changes for efficient rollback
        const passphraseChanges = {
            deleted: [] as Array<{ id: number, passphrase: string, isActive: boolean, updatedAt: any }>,
            updated: [] as Array<{ id: number, oldValue: string, newValue: string, createdAt: any, updatedAt: any }>,
            inserted: [] as Array<{ id: number, passphrase:string, created_at: string, updated_at: string }>,
            leftOver: [] as Array<{ id: number, passphrase:string }> | undefined,
        };

        try {

            this.info(`Updating PAN ${panId} for network id: ${id}`);
            this.info(`Patch Request Body: ${JSON.stringify(updateData)}`);

            // Verify Organization access
            const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId", configuration FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            
            if (!nwRes || nwRes.length === 0) {
                this.error(`updatePan: Network ID: ${id} not found or inactive`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND,
                )
            }
            
            const {orgId, configuration} = nwRes?.[0]
            const ssid = configuration?.wireless?.ssid

            await this.orgUtil.verifyParent(orgId);
            
            const authToken = configuration?.wireless?.mpskAuthToken

            // Check if Network has VLAN ranges configured
            const vlanRanges = configuration?.general?.dynamicVlan;
            if (!Array.isArray(vlanRanges) || vlanRanges.length === 0) {
                throw new Error('No VLAN ranges found for the Network, please configure VLAN ranges before adding PAN.');
            }

            // Check if PAN exists and belongs to the network
            const panCheckQuery = `
                SELECT 
                    p.pan_id AS "panId",
                    p.pan,
                    p.org_id AS "orgId",
                    p.network_id AS "networkId",
                    p.enabled,
                    p.name,
                    p.email,
                    p.phone_number AS "phoneNumber",
                    p.unit_name AS "unitName",
                    p.friendly_name AS "friendlyName",
                    p.vlan,
                    p.upload_rate AS "uploadRate",
                    p.download_rate AS "downloadRate",
                    p.expires_at AS "expiresAt",
                    p.updated_at AS "updatedAt"
                FROM pan p
                WHERE p.pan_id = $1 AND p.network_id = $2 AND p.is_active = true
            `;

            const panCheck: any = await this.tmDataSource.execute(panCheckQuery, [panId, id]);

            if (!panCheck || panCheck.length === 0) {
                this.error(`updatePan: PAN ID: ${panId} not found for network ${id}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.PAN_NOT_FOUND,
                    ErrorCode.PAN_NOT_FOUND,
                )
            }

            // Store original values for rollback
            originalPan = panCheck[0];

            // **NEW: Get actual fields that need updating**
            const { hasChanges, updateData: actualUpdateData, fieldChanges } = await this.getActualUpdateFields(id, panId, updateData, originalPan);

            this.info(`Field changes detected: ${JSON.stringify(fieldChanges)}`);
            this.info(`Actual update data: ${JSON.stringify(actualUpdateData)}`);

            // If no changes detected, return early
            if (!hasChanges && (updateData.passphrases === undefined || updateData.passphrases.length === 0)) {
                this.info(`No changes detected for PAN ${panId}, skipping update`);
                return originalPan;
            }

            // Replace updateData with actualUpdateData for all subsequent operations
            updateData = actualUpdateData;

            // Validate VLAN if present in Update Data
            if(!isNaN(actualUpdateData?.vlan)) {
                const isVlanValid = this.vlanValidation(actualUpdateData.vlan, vlanRanges);
                if (!isVlanValid) {
                    throw new Error(`VLAN ${actualUpdateData.vlan} is not within allowed ranges`);
                }
            }
            
            // Check if Expires At should not be less than now()
            if (updateData?.expiresAt) {
                this.expiryDateValidation(updateData.expiresAt);
            }

            // OPTIMIZED: Collect all IDs to fetch data in a single query
                const idsToDelete: number[] = [];
                const idsToUpdate: number[] = [];
                const updateMap = new Map<number, string>(); // id -> new value

            // STEP 1: Handle passphrase operations - Track ONLY changes
            if (updateData.passphrases && Array.isArray(updateData.passphrases)) {
                // First, get current active passphrases count
                const currentPassphrasesQuery = `
                    SELECT 
                        passphrase_id as "passphraseId",
                        passphrase,
                        is_active as "isActive",
                        created_at as "createdAt",
                        updated_at as "updatedAt"
                    FROM pan_passphrases
                    WHERE pan_id = $1 AND is_active = true
                `;
                const currentPassphrases: any = await this.tmDataSource.execute(currentPassphrasesQuery, [panId]);
                let activePassphrasesCount = parseInt(currentPassphrases?.length) || 0;
                
                
                // Verify Passphrase Ids if passed for UPDATE/DELETE, all should belong to the PAN

                // Current Passphrase IDs from DB
                const activePassphraseId = currentPassphrases?.map((pp: any) => pp.passphraseId) || [];
                
                // Extracted IDs from updateData
                const updatePassphraseIds = updateData?.passphrases?.filter((p: any) => p.id !== undefined && p.id !== null).map((p: any) => p.id) || [];
                if(updatePassphraseIds.length > 0) {
                    const invalidIds = updatePassphraseIds.filter((id: number) => !activePassphraseId.includes(id));
                    if (invalidIds.length > 0) {
                        throw new Error(`Passphrase ID(s): ${invalidIds.join(', ')} do not exist for this PAN`);
                    }
                }

                // Calculate the net change in passphrases
                let toDelete = 0;
                let toAdd = 0;

                for (const pp of updateData.passphrases) {
                    if (pp.id && pp.delete === true) toDelete++;
                    else if (!pp.id && pp.value) toAdd++;
                }

                const finalCount = activePassphrasesCount - toDelete + toAdd;

                if (finalCount > 10) {
                    this.error(`Maximum 10 passphrases are allowed per PAN.`);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.PASSPHRASE_LIMIT_EXCEEDED,
                        ErrorCode.PASSPHRASE_LIMIT_EXCEEDED,
                    );
                }

                // Check passphrases array value key are unique
                const passphraseValues = new Set<string>();
                for (const pp of updateData.passphrases) {
                    this.debug('Processing passphrases:', updateData.passphrases);
                    if (pp.value && !pp.delete) {
                        if (passphraseValues.has(pp.value)) {
                            throw new Error(`Duplicate passphrase values are not allowed in the request`);
                        }
                        passphraseValues.add(pp.value);
                    }
                }

                for (const pp of updateData.passphrases) {
                    if (pp.id && pp.delete === true) {
                        idsToDelete.push(pp.id);
                    } else if (pp.id && pp.value) {
                        // Validate passphrase format early
                        if (pp.value.length < 8 || pp.value.length > 63) {
                            throw new Error(`Passphrase must be between 8 and 63 characters`);
                        }
                        idsToUpdate.push(pp.id);
                        updateMap.set(pp.id, pp.value);
                    }
                }

                // Fetch all existing passphrase data in ONE query
                const allIds = [...idsToDelete, ...idsToUpdate];
                let existingPassphraseData: Map<number, any> = new Map();

                if (allIds.length > 0) {
                    const existingData = currentPassphrases
                        .filter((p: any) => allIds.includes(p.passphraseId))
                        .map((p: any) => ({
                            passphraseId: p.passphraseId,
                            passphrase: p.passphrase,
                            isActive: true, // These are active since we filtered from active passphrases
                            createdAt: p.createdAt,
                            updatedAt: p.updatedAt
                        }));
                    
                    // Build a map for quick lookup
                    existingData.forEach((row: any) => {
                        existingPassphraseData.set(row.passphraseId, {
                            passphrase: row.passphrase,
                            isActive: row.isActive,
                            createdAt: row.createdAt,
                            updatedAt: row.updatedAt
                        });
                    });
                }

                // Process deletions - Track for rollback and batch delete
                for (const ppId of idsToDelete) {
                    const existing = existingPassphraseData.get(ppId);
                    if (existing) {
                        // Track for rollback
                        passphraseChanges.deleted.push({
                            id: ppId,
                            passphrase: existing.passphrase,
                            isActive: existing.isActive,
                            updatedAt: existing.updatedAt
                        });
                    }
                }

                // Batch delete all passphrases
                if (idsToDelete.length > 0) {
                    const deleteQuery = `
                        UPDATE pan_passphrases
                        SET is_active = false, updated_at = NOW()
                        WHERE passphrase_id = ANY($1::int[]) AND pan_id = $2 AND is_active = true
                    `;
                    await this.tmDataSourceMaster.execute(deleteQuery, [idsToDelete, panId], txOptions);
                    this.info(`Passphrase(s) marked inactive`);
                }

                // Process insertions (new passphrases) - Collect and validate first
                const newPassphrases: string[] = [];
                for (const pp of updateData.passphrases) {
                    if (!pp.id && pp.value) {
                        // Validate passphrase format
                        if (pp.value.length < 8 || pp.value.length > 63) {
                            throw new Error(`Passphrase must be between 8 and 63 characters`);
                        }
                        newPassphrases.push(pp.value);
                    }
                }

                // Batch insert all new passphrases
                if (newPassphrases.length > 0) {
                    // Check for duplicates
                    const isDuplicate = await this.checkPassphraseExists(id, newPassphrases);
                    if (isDuplicate) {
                        throw new Error(`Passphrase entered already exists for this network`);
                    }

                    // Build bulk insert query with VALUES for each passphrase
                    const valuesClauses = newPassphrases.map((_, idx) => `($1, $${idx + 2}, NOW(), NOW())`).join(', ');
                    const insertQuery = `
                        INSERT INTO pan_passphrases (pan_id, passphrase, created_at, updated_at)
                        VALUES ${valuesClauses}
                        RETURNING passphrase, passphrase_id, created_at, updated_at
                    `;
                    const insertResult: any = await this.tmDataSourceMaster.execute(insertQuery, [panId, ...newPassphrases], txOptions);
                    
                    // Track all new IDs for rollback
                    if (insertResult && insertResult.length > 0) {
                        insertResult.forEach((row: any) => {
                            passphraseChanges.inserted.push({
                                id: row.passphrase_id,
                                passphrase: row.passphrase,
                                created_at: row.created_at,
                                updated_at: row.updated_at
                            });
                        });
                    }

                    this.info(`${newPassphrases.length} new passphrase(s) added in batch`);
                }

                // Process updates
                for (const ppId of idsToUpdate) {
                    const existing = existingPassphraseData.get(ppId);
                    const newValue = updateMap.get(ppId);
                    
                    if (existing && newValue) {
                        // Skip update if value is unchanged
                        if (existing.passphrase === newValue) {
                            this.info(`Passphrase ${ppId} unchanged, skipping update`);
                            continue;
                        }

                        // Check for duplicates (excluding current passphrase being updated)
                        const dupCheckQuery = `
                            SELECT pp.passphrase 
                            FROM pan_passphrases pp
                            INNER JOIN pan p ON pp.pan_id = p.pan_id
                            WHERE p.network_id = $1 
                                AND pp.is_active = true
                                AND pp.passphrase = $2
                        `;
                        const dupCheck: any = await this.tmDataSource.execute(dupCheckQuery, [id, newValue]);
                        if (dupCheck && dupCheck.length > 0) {
                            throw new Error(`Passphrase entered already exists for this network`);
                        }

                        // Track for rollback
                        passphraseChanges.updated.push({
                            id: ppId,
                            oldValue: existing.passphrase,
                            newValue: newValue,
                            createdAt: existing.createdAt,
                            updatedAt: existing.updatedAt
                        });

                        const updateQuery = `
                            UPDATE pan_passphrases
                            SET passphrase = $1, updated_at = NOW()
                            WHERE passphrase_id = $2 AND pan_id = $3 AND is_active = true
                        `;
                        await this.tmDataSourceMaster.execute(updateQuery, [newValue, ppId, panId], txOptions);
                        this.info(`Passphrase ${ppId} updated`);
                    }
                }
            }

            // STEP 2: Update PAN in TM database
            const updateFields: string[] = [];
            const updateValues: any[] = [];
            let paramIndex = 1;

            if (updateData.pan !== undefined) {
                updateFields.push(`pan = $${paramIndex++}`);
                updateValues.push(updateData.pan);
            }
            if (updateData.name !== undefined) {
                updateFields.push(`name = $${paramIndex++}`);
                updateValues.push(updateData.name);
            }
            if (updateData.email !== undefined) {
                updateFields.push(`email = $${paramIndex++}`);
                updateValues.push(updateData.email);
            }
            if (updateData.phoneNumber !== undefined) {
                updateFields.push(`phone_number = $${paramIndex++}`);
                updateValues.push(updateData.phoneNumber);
            }
            if (updateData.unitName !== undefined) {
                updateFields.push(`unit_name = $${paramIndex++}`);
                updateValues.push(updateData.unitName);
            }
            if (updateData.friendlyName !== undefined) {
                updateFields.push(`friendly_name = $${paramIndex++}`);
                updateValues.push(updateData.friendlyName);
            }
            if (updateData.vlan !== undefined) {
                updateFields.push(`vlan = $${paramIndex++}`);
                updateValues.push(updateData.vlan);
            }
            if (updateData.uploadRate !== undefined) {
                updateFields.push(`upload_rate = $${paramIndex++}`);
                updateValues.push(updateData.uploadRate);
            }
            if (updateData.downloadRate !== undefined) {
                updateFields.push(`download_rate = $${paramIndex++}`);
                updateValues.push(updateData.downloadRate);
            }
            if (updateData.expiresAt !== undefined) {
                updateFields.push(`expires_at = $${paramIndex++}`);
                updateValues.push(updateData.expiresAt);
            }
            if (updateData.enabled !== undefined) {
                updateFields.push(`enabled = $${paramIndex++}`);
                updateValues.push(updateData.enabled);
            }

            if (updateFields.length > 0) {
                updateFields.push(`updated_at = NOW()`);
                updateValues.push(panId);
                updateValues.push(id);

                const updateQuery = `
                    UPDATE pan
                    SET ${updateFields.join(', ')}
                    WHERE pan_id = $${paramIndex++} AND network_id = $${paramIndex++} AND is_active = true
                    RETURNING *
                `;

                await this.tmDataSourceMaster.execute(updateQuery, updateValues, txOptions);
                this.info(`PAN ${panId} updated in Telemetry Database`);
            }

            // Commit TM transaction before updating NW database
            await tmTx.commit();
            tmCommitted = true;
            this.info(`TM transaction committed successfully for PAN ID: ${panId}`);

            // Get updated PAN details
            const updatedPanQuery = `
                SELECT 
                    p.pan_id AS "panId",
                    p.pan,
                    p.org_id AS "orgId",
                    p.network_id AS "networkId",
                    p.enabled,
                    p.name,
                    p.email,
                    p.phone_number AS "phoneNumber",
                    p.unit_name AS "unitName",
                    p.friendly_name AS "friendlyName",
                    p.vlan,
                    p.upload_rate AS "uploadRate",
                    p.download_rate AS "downloadRate",
                    p.expires_at AS "expiresAt",
                    p.updated_at AS "updatedAt"
                FROM pan p
                WHERE p.pan_id = $1 AND p.is_active = true
            `;

            const updatedPan: any = await this.tmDataSource.execute(updatedPanQuery, [panId]);

            // STEP 3: Update MPSK Service
            await this.syncPANToMPSK(id, panId, ssid, authToken, originalPan, updatedPan[0], updateData, passphraseChanges, idsToDelete, idsToUpdate);

            // STEP 4: Update PAN in NW database (only fields that exist in NW schema)
            const nwUpdateFields: string[] = [];
            const nwUpdateValues: any[] = [];
            let nwParamIndex = 1;

            if (updateData.vlan !== undefined) {
                nwUpdateFields.push(`vlan = $${nwParamIndex++}`);
                nwUpdateValues.push(updateData.vlan);
            }
            if (updateData.expiresAt !== undefined) {
                nwUpdateFields.push(`expires_at = $${nwParamIndex++}`);
                nwUpdateValues.push(updateData.expiresAt);
            }
            if (updateData.enabled !== undefined) {
                nwUpdateFields.push(`enabled = $${nwParamIndex++}`);
                nwUpdateValues.push(updateData.enabled);
            }

            if (nwUpdateFields.length > 0) {
                nwUpdateFields.push(`updated_at = NOW()`);
                nwUpdateValues.push(panId);
                nwUpdateValues.push(id);

                const nwUpdateQuery = `
                    UPDATE pan
                    SET ${nwUpdateFields.join(', ')}
                    WHERE pan_id = $${nwParamIndex++} AND network_id = $${nwParamIndex++}
                `;

                await this.infraDataSourceMaster.execute(nwUpdateQuery, nwUpdateValues);
                nwPanUpdated = true;
                this.info(`PAN ${panId} updated in Network Database`);
            }


            // STEP 5: Disconnect clients if passphrase is deleted.
            const idsToDisconnect = [...idsToDelete, ...idsToUpdate]
            if (idsToDelete.length > 0) {
                this.apCommandsService.disconnectClientForPAN(id, panId, idsToDisconnect, this.currentUser.email, this.currentUser.userName);
            }

            return updatedPan[0];

        } catch (updateError: any) {
            this.error(`Update operation failed: ${updateError.message}`);

            // If TM was committed but NW failed, manually revert TM changes
            if (tmCommitted) {
                this.info(`TM already committed, performing manual rollback`);

                try {
                    // Revert TM PAN fields
                    const tmRollbackFields: string[] = [];
                    const tmRollbackValues: any[] = [];
                    let tmRollbackIndex = 1;

                    if (updateData.name !== undefined) {
                        tmRollbackFields.push(`pan = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.pan);
                    }
                    if (updateData.name !== undefined) {
                        tmRollbackFields.push(`name = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.name);
                    }
                    if (updateData.email !== undefined) {
                        tmRollbackFields.push(`email = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.email);
                    }
                    if (updateData.phoneNumber !== undefined) {
                        tmRollbackFields.push(`phone_number = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.phone_number);
                    }
                    if (updateData.unitName !== undefined) {
                        tmRollbackFields.push(`unit_name = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.unit_name);
                    }
                    if (updateData.friendlyName !== undefined) {
                        tmRollbackFields.push(`friendly_name = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.friendly_name);
                    }
                    if (updateData.vlan !== undefined) {
                        tmRollbackFields.push(`vlan = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.vlan);
                    }
                    if (updateData.uploadRate !== undefined) {
                        tmRollbackFields.push(`upload_rate = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.upload_rate);
                    }
                    if (updateData.downloadRate !== undefined) {
                        tmRollbackFields.push(`download_rate = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.download_rate);
                    }
                    if (updateData.expiresAt !== undefined) {
                        tmRollbackFields.push(`expires_at = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.expires_at);
                    }
                    if (updateData.enabled !== undefined) {
                        tmRollbackFields.push(`enabled = $${tmRollbackIndex++}`);
                        tmRollbackValues.push(originalPan.enabled);
                    }

                    if (tmRollbackFields.length > 0) {
                        tmRollbackValues.push(panId);
                        const tmRollbackQuery = `
                            UPDATE pan SET ${tmRollbackFields.join(', ')}
                            WHERE pan_id = $${tmRollbackIndex++}
                        `;
                        await this.tmDataSourceMaster.execute(tmRollbackQuery, tmRollbackValues);
                        this.info(`Reverted TM PAN changes`);
                    }

                    // OPTIMIZED ROLLBACK: Batch operations for passphrase changes
                    if (updateData.passphrases && Array.isArray(updateData.passphrases)) {
                        // 1. Restore deleted passphrases (re-activate them with original timestamps) - BATCH
                        if (passphraseChanges.deleted.length > 0) {
                            // Use CASE statement to restore individual timestamps
                            const deletedIds = passphraseChanges.deleted.map(d => d.id);
                            const whenClauses = passphraseChanges.deleted
                                .map((d, idx) => `WHEN ${d.id} THEN $${idx + 2}::timestamp with time zone`)
                                .join(' ');
                            
                            const timestampParams = passphraseChanges.deleted.map(d => d.updatedAt);
                            
                            const restoreQuery = `
                                UPDATE pan_passphrases 
                                SET is_active = true,
                                    updated_at = CASE passphrase_id 
                                        ${whenClauses}
                                    END
                                WHERE passphrase_id = ANY($1::int[])
                            `;
                            
                            await this.tmDataSourceMaster.execute(restoreQuery, [deletedIds, ...timestampParams]);
                            this.info(`Restored ${passphraseChanges.deleted.length} deleted passphrase(s) with original timestamps in batch`);
                        }

                        // 2. Revert updated passphrases to old values with original timestamps - BATCH
                        if (passphraseChanges.updated.length > 0) {
                            const updatedIds = passphraseChanges.updated.map(u => u.id);
                            const passphraseCases = passphraseChanges.updated
                                .map((u, idx) => `WHEN ${u.id} THEN $${idx + 2}`)
                                .join(' ');
                            const timestampCases = passphraseChanges.updated
                                .map((u, idx) => `WHEN ${u.id} THEN $${idx + 2 + passphraseChanges.updated.length}::timestamp with time zone`)
                                .join(' ');
                            
                            const passphraseParams = passphraseChanges.updated.map(u => u.oldValue);
                            const timestampParams = passphraseChanges.updated.map(u => u.updatedAt);
                            
                            const revertQuery = `
                                UPDATE pan_passphrases 
                                SET passphrase = CASE passphrase_id 
                                        ${passphraseCases}
                                    END,
                                    updated_at = CASE passphrase_id 
                                        ${timestampCases}
                                    END
                                WHERE passphrase_id = ANY($1::int[])
                            `;
                            
                            await this.tmDataSourceMaster.execute(revertQuery, [
                                updatedIds, 
                                ...passphraseParams, 
                                ...timestampParams
                            ]);
                            this.info(`Reverted ${passphraseChanges.updated.length} updated passphrase(s) with original timestamps in batch`);
                        }

                        // 3. Delete newly inserted passphrases - BATCH
                        if (passphraseChanges.inserted.length > 0) {
                            const insertedIds = passphraseChanges.inserted.map(i => i.id);
                            
                            const deleteQuery = `
                                DELETE FROM pan_passphrases 
                                WHERE passphrase_id = ANY($1::int[])
                            `;
                            
                            await this.tmDataSourceMaster.execute(deleteQuery, [insertedIds]);
                            this.info(`Deleted ${passphraseChanges.inserted.length} newly inserted passphrase(s) in batch`);
                        }

                        this.info(`Optimized passphrase rollback completed with original timestamps preserved`);
                    }

                    // Rollback MPSK service changes
                    this.info(`Initiating MPSK service rollback...`);
                    await this.rollbackMPSKChanges(id, panId, ssid, originalPan, passphraseChanges);

                } catch (rollbackError: any) {
                    this.error(`Manual TM rollback failed: ${rollbackError.message}`);
                }

                // Rollback NW PAN update if it was successful
                if (nwPanUpdated) {
                    try {
                        const nwRollbackFields: string[] = [];
                        const nwRollbackValues: any[] = [];
                        let nwRollbackIndex = 1;

                        if (updateData.vlan !== undefined) {
                            nwRollbackFields.push(`vlan = $${nwRollbackIndex++}`);
                            nwRollbackValues.push(originalPan.vlan);
                        }
                        if (updateData.expiresAt !== undefined) {
                            nwRollbackFields.push(`expires_at = $${nwRollbackIndex++}`);
                            nwRollbackValues.push(originalPan.expires_at);
                        }
                        if (updateData.enabled !== undefined) {
                            nwRollbackFields.push(`enabled = $${nwRollbackIndex++}`);
                            nwRollbackValues.push(originalPan.enabled);
                        }

                        if (nwRollbackFields.length > 0) {
                            nwRollbackValues.push(panId);
                            const nwRollbackQuery = `
                                UPDATE pan SET ${nwRollbackFields.join(', ')}
                                WHERE pan_id = $${nwRollbackIndex++}
                            `;
                            await this.infraDataSourceMaster.execute(nwRollbackQuery, nwRollbackValues);
                            this.info(`Rolled back NW PAN update`);
                        }
                    } catch (rollbackError: any) {
                        this.error(`NW rollback failed: ${rollbackError.message}`);
                    }
                }
            } else {
                // TM not yet committed, can use transaction rollback
                await tmTx.rollback();
                this.info(`TM transaction rolled back successfully`);
            }

            Util.throwInternalError(updateError);            
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.PAN.VIEW] }
    })
    @post('/access/network/{id}/passphrase/{passphraseId}/share', {
        responses: {
            '200': {
                description: 'Passphrase shared successfully via Kafka',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                success: {type: 'boolean'}
                            }
                        }
                    }
                }
            },
        },
        summary: "Share passphrase and WiFi QR code via email",
        description: `Sends an email containing WiFi passphrase and QR code to a specified recipient via Kafka messaging service.

**Purpose:**
- Shares WiFi network credentials with guests or residents via email
- Includes QR code for easy device onboarding
- Sends email notification through Kafka to email service

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- Passphrase must exist, be active, and belong to an active PAN in the specified network
- User must have access to the organization owning the network
- Request must contain exactly one recipient email address
- Email address must be in valid format

**Path Parameters:**
- \`id\` - Network ID containing the passphrase
- \`passphraseId\` - Passphrase ID to share

**Required Fields:**
- \`recipients\` - Array with exactly one email address

**Request Body:**
- \`recipients\` (required) - Array containing one email address in valid format

**Response:**
- Returns object with \`success: true\` when email is queued successfully

**Behavior:**
- Retrieves network SSID, security type, and PAN name
- Fetches passphrase value for the specified ID
- Generates WiFi QR code in base64 PNG format
- Maps security type to QR code format (\`WPA\`, \`WPA2\`, etc.)
- Creates email payload with passphrase, QR code, and network details
- Publishes message to Kafka topic via \`KAFKA.TOPIC.EMAIL_TOPIC\` constant (currently \`cloud_email\`) for email service
- Email includes:
  - SSID (network name)
  - Passphrase value
  - PAN name (if available)
  - QR code as base64 image attachment
- Returns immediately after Kafka publish (asynchronous email delivery)

**Error Responses:**
- \`400\` - Invalid request body, no recipients, or invalid email format
- \`403\` - User does not have access to the organization
- \`404\` - Network or passphrase not found
- \`500\` - Internal server error, QR code generation failure, or Kafka publishing error`,
    })
    @tags("APIs")
    async sharePassphrase(
        @param(networkIdPath) id: number,
        @param(passphraseIdPath) passphraseId: number,
        @requestBody({
            description: 'Email recipients for sharing passphrase',
            required: true,
            content: {
                'application/json': {
                    schema: {
                        type: 'object',
                        required: ['recipients'],
                        properties: {
                            recipients: {
                                type: 'array',
                                items: {
                                    type: 'string',
                                    format: 'email'
                                },
                                minItems: 1,
                                maxItems: 1,
                                description: 'One email address to send the passphrase to'
                            }
                        }
                    }
                }
            }
        })
        requestData: { recipients: string[] },
    ): Promise<any> {
        try {
            this.info(`Sharing passphrase ${passphraseId} for network ${id}`);

            // Validate recipients array
            if (!requestData || !requestData.recipients || !Array.isArray(requestData.recipients)) {
                Util.throwCustomError(
                    400,
                    'Recipients array is required',
                    ErrorCode.BODY_NOT_SENT,
                );
            }

            if (requestData.recipients.length === 0) {
                Util.throwCustomError(
                    400,
                    'At least one recipient email is required',
                    ErrorCode.BODY_NOT_SENT,
                );
            }

            // Validate email format for each recipient
            const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
            for (const email of requestData.recipients) {
                if (!email || typeof email !== 'string' || !emailRegex.test(email)) {
                    Util.throwCustomError(
                        400,
                        `Invalid email address: ${email}`,
                        ErrorCode.BODY_NOT_SENT,
                    );
                }
            }

            this.info(`Recipients: ${requestData.recipients.join(', ')} | Network ID: ${id} | Passphrase ID: ${passphraseId}`);

            // Verify Organization access
            const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId", configuration FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            
            if (!nwRes || nwRes.length === 0) {
                this.error(`sharePassphrase: Network ID: ${id} not found or inactive`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND,
                )
            }
            
            const {orgId, configuration} = nwRes?.[0];
            const ssid = configuration?.wireless?.ssid
            const securityType = configuration?.securityType;

            await this.orgUtil.verifyParent(orgId);

            // Get passphrase and PAN details
            const passphraseQuery = `
                SELECT 
                    pp.passphrase,
                    p.name
                FROM pan_passphrases pp
                INNER JOIN pan p ON (p.pan_id = pp.pan_id AND p.is_active = true)
                WHERE pp.passphrase_id = $1 
                    AND p.is_active = true 
                    AND p.network_id = $2
                    AND pp.is_active = true
            `;

            const passphraseResult: any = await this.tmDataSource.execute(passphraseQuery, [passphraseId, id]);

            if (!passphraseResult || passphraseResult.length === 0) {
                this.error(`sharePassphrase: Passphrase ID: ${passphraseId} not found for network ${id}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.PAN_NOT_FOUND,
                    ErrorCode.PAN_NOT_FOUND,
                )
            }

            const { passphrase, name } = passphraseResult[0];

            // Generate QR code
            let security = (qrPassphraseMapping as any)[securityType] || "WPA"
            const wifiString = `WIFI:T:${security};S:${ssid};P:${passphrase};;`;

            this.info(`WiFi QR Code String: ${wifiString}`);

            const qrCodeDataURL = await QRCode.toDataURL(wifiString, {
                errorCorrectionLevel: 'M',
                type: 'image/png',
                width: 300,
                margin: 1
            });


            for(const email of requestData?.recipients) {
                this.info(`Prepared to send passphrase to: ${email}`);
                
                // Prepare Kafka message payload for each recipient
                const kafkaPayload = {
                    orgId: orgId,
                    ssid: ssid,
                    passphrase: passphrase,
                    name: name,
                    email: email,
                    qrcode: qrCodeDataURL
                };

                // // Send single message to Kafka with all recipients
                const kafkaMessage = {
                    id: this.currentUser?.identityId || 'system',
                    message: {
                        category: KAFKA.CATEGORY.PASSPHRASE_EMAIL,
                        data: kafkaPayload
                    },
                    timestamp: Date.now()
                };

                await this.kafkaProducer.send(
                    KAFKA.TOPIC.EMAIL_TOPIC,
                    this.currentUser?.identityId || 'system',
                    [{
                        value: JSON.stringify(kafkaMessage)
                    }]
                );
            }
            
            this.info(`Passphrase ID: ${passphraseId} shared successfully to ${requestData.recipients.length} recipient(s): ${requestData.recipients.join(', ')}`);

            return {
                success: true
            }

        } catch (error: any) {
            this.error(`sharePassphrase: Error: `, error);
            Util.throwInternalError(error);
        }
    }

@authenticate({
    strategy: 'auth0-jwt',
    options: { scopes: [PERMISSION.PAN.MANAGE] }
})
@post('/access/network/{id}/pan/import', {
    responses: {
        '202': {
            description: 'PAN import initiated - processing in background',
        },
    },
    summary: "Bulk import PANs from CSV file with validation",
    description: `Imports multiple PANs from CSV file or JSON data with preview mode for validation before actual creation.

**Purpose:**
- Bulk creates up to 1000 PANs from CSV data
- Supports preview mode to validate data without creating PANs
- Validates passphrases for duplicates before creation
- Processes imports in background for large datasets

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- User must have access to the organization owning the network
- Network must have VLAN ranges configured
- Total PANs after import must not exceed 1000
- CSV must contain required headers: \`Pan\`, \`VLAN\`, \`Enabled\`
- Each PAN's VLAN must fall within allowed network ranges
- Passphrases validated for uniqueness within CSV and against database
- Each passphrase must be 8-63 characters
- Expiry dates must be in future if provided

**Path Parameters:**
- \`id\` - Network ID to import PANs into

**Query Parameters:**
- \`preview\` - If \`true\`, validates data and returns results without creating PANs (default: \`false\`)

**Request Body:**
- Accepts \`multipart/form-data\` with \`file\` field (CSV file upload)
- OR \`application/json\` with \`csvData\` field (CSV string)

**CSV Format:**
- Required columns: \`Pan\`, \`VLAN\`, \`Enabled\`
- Optional columns: \`Name\`, \`Email\`, \`Phone Number\`, \`Friendly Name\`, \`Unit Name\`, \`Upload Rate\`, \`Download Rate\`, \`Expires At\`
- Passphrase columns: \`Passphrase_1\` through \`Passphrase_10\` (up to 10 per PAN)
- First row can be headers (auto-detected) or custom headers can be provided

**Response:**
- **Preview mode (\`preview=true\`)**: Returns validation results with errors per row synchronously
- **Import mode (\`preview=false\`)**: Returns HTTP 202 with status \`in_progress\` immediately, processing continues in background

**Behavior:**
- Parses CSV data into JSON objects with row number tracking
- Validates each PAN's fields and passphrases
- Preview mode:
  - Validates all data synchronously
  - Returns array with validation status for each row
  - Includes detailed error messages per row
  - No PANs created
- Import mode:
  - Returns immediately with 202 status
  - Spawns background task to create PANs
  - Processes up to 20 PANs concurrently
  - Creates PANs in both Telemetry and Network databases
  - Registers passphrases with MPSK service
  - Continues on individual failures, collects errors
  - Background task logs completion status
- Duplicate passphrase detection:
  - Within CSV rows
  - Across CSV rows
  - Against existing database passphrases
- Empty or invalid rows are skipped with error messages

**Error Responses:**
- \`400\` - Invalid CSV format or missing required headers
- \`403\` - User does not have access to the organization
- \`404\` - Network not found or organization not found
- \`422\` - Total PAN limit exceeded (1000 max), validation errors in CSV data, or all rows invalid
- \`500\` - Internal server error`,
})
@tags("APIs")
async importPanList(
    @param(networkIdPath) id: number,
    @param.query.boolean('preview') preview?: boolean,
    @inject(RestBindings.Http.REQUEST) request?: Request,
    @requestBody({
        description: 'CSV file with PAN data or JSON body with csvData',
        required: true,
        content: {
            'multipart/form-data': {
                'x-parser': 'stream',
                schema: {
                    type: 'object',
                    properties: {
                        file: { type: 'string', format: 'binary' },
                    },
                },
            },
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                        csvData: { type: 'string' },
                    },
                },
            },
        },
    })
    requestData?: any,
): Promise<any> {
    try {
        this.info(`Importing PANs for network id: ${id}`);

        // verify network exists and org
        const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId", configuration FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);

        if (!nwRes || nwRes.length === 0) {
            this.error(`importPanList: Network ID: ${id} not found or inactive`);
            Util.throwCustomError(
                404,
                ErrorMessage.NETWORK_NOT_FOUND,
                ErrorCode.NETWORK_NOT_FOUND,
            );
        }
        const {orgId, configuration} = nwRes?.[0];
        const ssid = configuration?.wireless?.ssid

        const panCount = await this.tmDataSourceMaster.execute(`SELECT COUNT(*) as count FROM pan WHERE network_id = $1 and is_active = true`, [id]);

        await this.orgUtil.verifyParent(orgId);

        const authToken = configuration?.wireless?.mpskAuthToken

        // verify organization exists in repo
        const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true } });
        if (!orgRes) {
            this.error(`importPanList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`);
            Util.throwCustomError(
                404,
                ErrorMessage.ORGANIZATION_NOT_FOUND,
                ErrorCode.ORGANIZATION_NOT_FOUND,
            );
        }

        // Check if Network has VLAN ranges configured
        const vlanRanges = configuration?.general?.dynamicVlan;
        if (!Array.isArray(vlanRanges) || vlanRanges.length === 0) {
            throw new Error('No VLAN ranges found for the Network, please configure VLAN ranges before adding PAN.');
        }

        // extract csvData either from JSON body or from multipart file
        let csvData: string | undefined;
        let providedHeaders: string[] | undefined;

        const contentType = request?.headers?.['content-type'] || request?.headers?.['Content-Type'] || '';
        if (contentType && typeof contentType === 'string' && contentType.toLowerCase().includes('multipart/form-data')) {
            // use multer via UploadService
            const uploader = this.uploadService.getUploader();
            await new Promise<void>((resolve, reject) => {
                uploader.single('file')(request as any, {} as any, (err: any) => {
                    if (err) return reject(err);
                    resolve();
                });
            });

            if (!request?.file || !request.file.buffer) {
                Util.throwCustomError(
                    400,
                    ErrorMessage.CSV_DATA_REQUIRED,
                    ErrorCode.CSV_DATA_REQUIRED,
                );
            }

            csvData = request!.file!.buffer.toString('utf8');

            // try to get headers from form field (if client sent headers[] as form fields)
            if ((request as any).body && (request as any).body.headers) {
                // form fields are strings; headers could be JSON string or array - try to parse
                try {
                    const h = (request as any).body.headers;
                    if (Array.isArray(h)) providedHeaders = h.map((s: string) => String(s).trim());
                    else {
                        const parsed = JSON.parse(h);
                        if (Array.isArray(parsed)) providedHeaders = parsed.map((s: string) => String(s).trim());
                    }
                } catch {
                    // ignore parse errors, treat as not provided
                }
            }
        } else {
            // application/json case
            csvData = requestData?.csvData || (typeof requestData === 'string' ? requestData : undefined);
            if (requestData?.headers && Array.isArray(requestData.headers)) {
                providedHeaders = requestData.headers.map((h: any) => String(h).trim());
            }
        }

        // Basic validations
        if (!csvData || typeof csvData !== 'string' || csvData.trim().length === 0) {
            Util.throwCustomError(
                400,
                ErrorMessage.CSV_DATA_REQUIRED,
                ErrorCode.CSV_DATA_REQUIRED,
            );
        }

        // optional preview default false
        preview = preview ?? false;

        // STEP: Parse CSV to JSON using your parseCSVToJSON, pass providedHeaders if any
        this.info(`Parsing CSV data...`);
        const csvRows = this.parseCSVToJSON(csvData!, providedHeaders);

        if (!csvRows || csvRows.length === 0) {
            Util.throwCustomError(
                400,
                ErrorMessage.INVALID_CSV_FORMAT,
                ErrorCode.INVALID_CSV_FORMAT,
            );
        }

        // required headers check
        const firstRow = csvRows[0];
        const requiredHeaders = ['Pan', 'VLAN', 'Enabled'];
        const missingHeaders = requiredHeaders.filter(h => !(h in firstRow));
        if (missingHeaders.length > 0) {
            Util.throwCustomError(
                400,
                `${ErrorMessage.MISSING_CSV_HEADERS}: ${missingHeaders.join(', ')}`,
                ErrorCode.MISSING_CSV_HEADERS,
            );
        }

        const totalPanAfterImport = (Number(panCount?.[0]?.count) || 0) + csvRows.length - 1;
        this.info(`Current PAN count: ${Number(panCount?.[0]?.count)}, Importing: ${csvRows.length - 1}, Total after import: ${totalPanAfterImport}`);
        if(totalPanAfterImport > 1000) {
            this.error(`createPan: Network ID: ${id} has reached maximum PAN limit of 1000`)
            Util.throwCustomError(
                422,
                ErrorMessage.PAN_LIMIT_EXCEEDED,
                ErrorCode.PAN_LIMIT_EXCEEDED,
            )
        }

        // If preview mode, proceed with full processing synchronously
        if (preview === true) {
            const result = await this.processImportPanList(id, orgId, ssid, csvRows, vlanRanges, authToken, true);
            return result;
        }

        // Non-preview mode: Run import in background and return immediately
        this.info(`Required header validation passed. Starting background import for ${csvRows.length} rows...`);
        
        // Spawn background task
        this.processImportPanList(id, orgId, ssid, csvRows, vlanRanges, authToken, false).catch((error) => {
            this.error(`Background PAN import failed for network ${id}:`, error);
        });

        // Return immediate response
        return {
            status: 'in_progress',
            message: 'PAN import initiated and is being processed in the background',
            totalRows: csvRows.length,
        };

    } catch (error: any) {
        this.error(`importPanList: Error: `, error);
        Util.throwInternalError(error);
    }
}

/**
 * Generate a human-readable WiFi passphrase suggestion
 * Format: ::XX.Word1.Word2.Word3.YY::
 */
@authenticate({
    strategy: 'auth0-jwt',
    options: { scopes: [PERMISSION.PAN.VIEW] }
})
@post('/access/network/{id}/passphrase/random', {
    responses: {
        '200': {
            description: 'Returns a human-readable passphrase suggestion',
            content: {
                'application/json': {
                    schema: {
                        type: 'object',
                        properties: {
                            suggestion: {type: 'string'}
                        }
                    }
                }
            },
        },
    },
    summary: "Generate unique human-readable passphrase suggestion",
    description: `Generates a random, memorable, and unique WiFi passphrase in a structured format.

**Purpose:**
- Creates user-friendly passphrase suggestions for easy communication
- Ensures uniqueness by checking against existing passphrases in the network
- Uses readable words combined with numbers for better memorability

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- User must have access to the organization owning the network
- Generated passphrase must not already exist in the network

**Path Parameters:**
- \`id\` - Network ID for which to generate passphrase

**Response:**
- Returns object with \`suggestion\` field containing unique passphrase string
- Format: \`::XX.Word1.Word2.Word3.YY::\` where \`XX\` and \`YY\` are random 2-digit numbers

**Behavior:**
- Generates passphrase format: \`::XX.Word1.Word2.Word3.YY::\`
- Uses word list containing 96 curated words (nature, animals, elements, virtues)
- Randomly selects 3 unique words from the word list
- Generates random 2-digit numbers (10-99) for prefix and suffix
- Example: \`::42.Mountain.Eagle.Swift.87::\`
- Checks database to ensure passphrase doesn't already exist
- Retries up to 100 times if duplicate found
- Words are capitalized for readability
- Total length: typically 30-40 characters (meets 8-63 character requirement)

**Error Responses:**
- \`403\` - User does not have access to the organization
- \`404\` - Network not found
- \`500\` - Internal server error or unable to generate unique passphrase after 100 attempts`,
})
@tags("APIs")
async generateRandomPassphrase(
    @param(networkIdPath) id: number,
): Promise<{ suggestion: string }> {
    try {
        this.info(`Generating random passphrase suggestion for network ${id}`);

        // Verify network exists and user has access
        const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId" FROM "Network" WHERE network_id = $1 AND is_active = true AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
        
        if (!nwRes || nwRes.length === 0) {
            this.error(`generateRandomPassphrase: Network ID: ${id} not found or inactive`)
            Util.throwCustomError(
                404,
                ErrorMessage.NETWORK_NOT_FOUND,
                ErrorCode.NETWORK_NOT_FOUND,
            )
        }
        
        const { orgId } = nwRes[0];
        await this.orgUtil.verifyParent(orgId);

        // Word list for passphrase generation
        const words = [
            'Dream', 'Hope', 'Light', 'Peace', 'Trust', 'Joy', 'Love', 'Faith',
            'Brave', 'Calm', 'Strong', 'Wise', 'Swift', 'Clear', 'Bright', 'Bold',
            'Mountain', 'River', 'Ocean', 'Forest', 'Meadow', 'Valley', 'Canyon', 'Desert',
            'Eagle', 'Wolf', 'Bear', 'Fox', 'Hawk', 'Owl', 'Lion', 'Tiger',
            'Thunder', 'Lightning', 'Storm', 'Wind', 'Rain', 'Snow', 'Cloud', 'Sun',
            'Ruby', 'Pearl', 'Diamond', 'Emerald', 'Sapphire', 'Crystal', 'Silver', 'Golden',
            'Phoenix', 'Dragon', 'Unicorn', 'Griffin', 'Knight', 'Wizard', 'Sage', 'Hero',
            'North', 'South', 'East', 'West', 'Star', 'Moon', 'Sky', 'Dawn',
            'Harvest', 'Spring', 'Summer', 'Autumn', 'Winter', 'Season', 'Garden', 'Blossom',
            'Victory', 'Journey', 'Quest', 'Glory', 'Honor', 'Legend', 'Spirit', 'Soul',
            'Farmers', 'Builders', 'Makers', 'Traders', 'Seekers', 'Keepers', 'Guardians', 'Warriors',
            'Succeed', 'Achieve', 'Prosper', 'Flourish', 'Thrive', 'Excel', 'Conquer', 'Triumph'
        ];

        let suggestion = '';
        let attempts = 0;
        const maxAttempts = 100; // Prevent infinite loop
        let isUnique = false;

        // Keep generating until we find a unique passphrase
        while (!isUnique && attempts < maxAttempts) {
            attempts++;

            // Generate random numbers (2 digits each)
            const firstNumber = Math.floor(Math.random() * 90) + 10; // 10-99
            const lastNumber = Math.floor(Math.random() * 90) + 10; // 10-99

            // Select 3 random words
            const selectedWords: string[] = [];
            const usedIndices = new Set<number>();
            
            while (selectedWords.length < 3) {
                const randomIndex = Math.floor(Math.random() * words.length);
                if (!usedIndices.has(randomIndex)) {
                    usedIndices.add(randomIndex);
                    selectedWords.push(words[randomIndex]);
                }
            }

            // Create passphrase in format ::XX.Word1.Word2.Word3.YY::
            suggestion = `::${firstNumber}.${selectedWords.join('.')}.${lastNumber}::`;

            // Check if this passphrase already exists in the database
            const checkQuery = `
                SELECT COUNT(*) as count 
                FROM pan_passphrases pp INNER JOIN pan p ON (p.pan_id = pp.pan_id AND p.is_active = true) 
                WHERE pp.passphrase = $1 
                AND p.is_active = true AND p.network_id = $2
                AND pp.is_active = true
            `;
            
            const existingPassphrase: any = await this.tmDataSource.execute(checkQuery, [suggestion, id]);
            const count = parseInt(existingPassphrase[0]?.count || '0');

            if (count === 0) {
                isUnique = true;
                this.info(`Generated unique passphrase suggestion: ${suggestion} (attempts: ${attempts})`);
            } else {
                this.info(`Passphrase ${suggestion} already exists, generating new one... (attempt ${attempts})`);
            }
        }

        if (!isUnique) {
            this.warn(`Could not generate unique passphrase after ${maxAttempts} attempts`);
            Util.throwCustomError(
                500,
                'Unable to generate a unique passphrase. Please try again.',
                ErrorCode.BODY_NOT_SENT,
            );
        }

        return { suggestion };

    } catch (error: any) {
        this.error(`generateRandomPassphrase: Error: `, error);
        throw Util.throwInternalError(error);
    }
}

    @authenticate({
        strategy: 'auth0-jwt',
        options: {scopes: [PERMISSION.PAN.MANAGE]},
    })
    @tags("APIs")
    @oas.response.file()
    @get('/access/network/{id}/pan/import/template', {
        responses: {
            '200': {
                description: 'CSV file',
                content: {
                    'text/csv': {
                        schema: {
                            type: 'string',
                            format: 'binary'
                        }
                    }
                }
            },
        },
        summary: "Download CSV template for PAN bulk import",
        description: `Downloads an empty CSV template file with proper headers for bulk importing PANs.

**Purpose:**
- Provides standardized CSV template for PAN bulk import
- Ensures users have correct column headers and format
- Simplifies bulk import preparation

**Key Validations:**
- Network must be of type \`PERSONAL_AREA_NETWORK\` and active
- User must have access to the organization owning the network

**Path Parameters:**
- \`id\` - Network ID for which to download template

**Response:**
- Returns CSV file as downloadable attachment
- Content-Type: \`text/csv\`
- Filename: \`PAN Import Template.csv\`
- Contains single header row with all supported column names

**CSV Template Headers:**
- Required columns: \`Pan\`, \`VLAN\`, \`Enabled\`
- Optional metadata: \`Name\`, \`Email\`, \`Phone Number\`, \`Friendly Name\`, \`Unit Name\`
- Optional limits: \`Upload Rate\`, \`Download Rate\`
- Optional expiry: \`Expires At\`
- Passphrase columns: \`Passphrase_1\` through \`Passphrase_10\`

**Behavior:**
- Generates CSV with headers only (no data rows)
- Headers ordered logically: required fields first, then metadata, then passphrases
- Uses proper CSV escaping for column names
- Sets appropriate response headers for file download
- Empty template ready to be filled with PAN data

**Error Responses:**
- \`403\` - User does not have access to the organization
- \`404\` - Network not found
- \`500\` - Internal server error`,
    })
    async exportSamplePanImportFile(
        @param(networkIdPath) id: number,
        @inject(RestBindings.Http.RESPONSE) res: Response,
    ): Promise<any | null> {
        try {
            this.info(`Exporting sample PAN import CSV template for network id: ${id}`);

            // Verify Organization access
            const nwRes: any = await this.infraDataSource.execute(`SELECT org_id as "orgId" FROM "Network" WHERE network_id = $1 AND is_active = true  AND network_service_type = $2`, [id, 'PERSONAL_AREA_NETWORK']);
            
            if (!nwRes || nwRes.length === 0) {
                this.error(`getPanList: Network ID: ${id} not found or inactive`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND,
                )
            }
            
            const orgId = nwRes?.[0]?.orgId;
            await this.orgUtil.verifyParent(orgId);

            let headers:any = ['Pan','VLAN','Name','Email','Phone Number','Enabled','Friendly Name','Unit Name','Upload Rate','Download Rate','Expires At','Passphrase_1','Passphrase_2','Passphrase_3','Passphrase_4','Passphrase_5','Passphrase_6','Passphrase_7','Passphrase_8','Passphrase_9','Passphrase_10']

            // Build rows
            const rows: string[] = [];
            rows.push(headers.map(this.csvEscape).join(','));

            const csv = rows.join('\n');
            const fileName = `PAN Import Template.csv`;
            res.contentType('text/csv');
            res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
            res.setHeader('Access-Control-Expose-Headers', 'Content-Disposition');
            res.send(csv);
            return res;

        } catch (error: any) {
            this.error(`exportSamplePanImportFile: Error: `, error);
            Util.throwInternalError(error);
        }
    }
}
