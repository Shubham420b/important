export const EError = ['ETIMEDOUT', 'ENOTFOUND', 'ECONNREFUSED', 'ECONNRESET', 'ERR_CANCELED']
export const SERVICE_TIMEOUT = 24 * 1000
export const TEST_API_TIMEOUT = 10 * 1000
export const INTERNAL_TIMEOUT = 5 * 1000

let maxExceptionCount : any = parseInt(process.env.ERROR_EXCEPTION_THRESHOLD ?? '100');

function isDatabaseError(error: any): boolean {

    if (error.code && typeof error.code === 'string') {
        const dbErrorCodes = ['08000', '08003', '08006', '08001', '08004', '57P01', '57P02', '57P03', '53300', 'ECONNREFUSED', 'ECONNRESET'];
        if (dbErrorCodes.includes(error.code)) return true;
    }

    const errorName = error.name || (error.constructor ? error.constructor.name : '');
    const dbErrorNames = ['SequelizeConnectionError', 'SequelizeDatabaseError', 'DatabaseError', 'PostgresError', 'PgError', 'ConnectionError'];
    if (dbErrorNames.some(name => errorName.includes(name))) return true;

    const errorMsg = error.message || '';
    const dbErrorPatterns = [
        /connection/i, /database/i, /pg/i, /postgres/i, /sql/i,
        /timeout/i, /terminate/i, /network/i, /closed/i,
        /connect/i, /ETIMEDOUT/i, /ENOTFOUND/i
    ];
    if (dbErrorPatterns.some(pattern => pattern.test(errorMsg))) return true;

    if (error.routine && error.severity) return true;

    return false;
}

let uncaughtExceptionCount = 0;
let unhandledRejectionCount = 0;

process.on('uncaughtException', (error: Error) => {
    uncaughtExceptionCount++;
    const logPrefix = `${new Date().toISOString()} UNCAUGHT_EXCEPTION times: ${uncaughtExceptionCount}`;
    console.error(logPrefix, error);
    console.error(logPrefix, error.name, error.message);
    console.error(logPrefix, error.stack || 'No stack trace available');


    if (isDatabaseError(error)) {
        if (uncaughtExceptionCount >= maxExceptionCount && maxExceptionCount != -1) {
            console.error(logPrefix, `Database error detected after ${maxExceptionCount} times - shutting down application`);
            setTimeout(() => {
                process.exit(1);
            }, 1000);
        } else {
            console.error(logPrefix, 'Database error detected - continuing execution');
        }
    } else {
        console.error(logPrefix, 'Non-database error - shutting down application');
        setTimeout(() => {
            process.exit(1);
        }, 1000);
    }
});

process.on('unhandledRejection', (reason: any) => {
    unhandledRejectionCount++;
    const logPrefix = `${new Date().toISOString()} UNHANDLED_PROMISE_REJECTION times: ${unhandledRejectionCount}`;
    console.error(logPrefix, reason);
    if (reason instanceof Error) {
        console.error(logPrefix, reason.name, reason.message);
        console.error(logPrefix, reason.stack || 'No stack trace available');
    } else {
        console.error(logPrefix, 'Rejection reason:', reason);
    }

    if (isDatabaseError(reason)) {
        if (unhandledRejectionCount >= maxExceptionCount && maxExceptionCount != -1) {
            console.error(logPrefix, `Database error detected after ${maxExceptionCount} times - shutting down application`);
            setTimeout(() => {
                process.exit(1);
            }, 1000);
        } else {
            console.error(logPrefix, 'Database rejection detected - continuing execution');
        }
    } else {
        console.error(logPrefix, 'Non-database rejection - shutting down application');
        setTimeout(() => {
            process.exit(1);
        }, 1000);
    }
});