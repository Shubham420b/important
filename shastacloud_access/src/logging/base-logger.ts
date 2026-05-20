
/***
 *
 * Service class for Custom Logger
 * @file base-logger.ts
 * @description Define key identity in logs.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
/**
 * Defines the log levels for the application.
 *
 * @remarks
 * This object is used to set the log level for different types of log messages.
 * The log levels are defined as follows:
 * - debug: 1 - Detailed information, typically of interest only when diagnosing problems.
 * - info: 2 - Confirmation that things are working as expected.
 * - warn: 3 - An indication that something unexpected happened, or indicative of some problem.
 * - error: 4 - An error occurred.
 * - fatal: 5 - A severe error occurred that caused the application to terminate.
 * - off: 6 - The highest possible rank and is intended to turn off logging.
 */

import {Constructor} from "@loopback/core";


type LOG_LEVEL = keyof typeof LOG_LEVELS
const LOG_LEVELS = { inspect: 0.5, debug: 1, info: 2, warn: 3, error: 4, fatal: 5, off: 6, };

/**
 * Constructs a new instance of the BaseLogger class with default or provided options.
 *
 * @remarks
 * The BaseLogger class provides a customizable logging mechanism with various log levels.
 * It includes methods for logging information, debug, warning, and error messages.
 * The class also includes a method for setting the identifier and a method for printing the logger instance as a string.
 *
 * @param options - An optional object containing configuration options for the logger.
 * If not provided, the default options are used.
 *
 * @example
 * ```typescript
 * const logger = new BaseLogger({ identifier: 'my-custom-identifier' });
 * ```
 */

export class BaseLogger {
  private method: string
  private url: string
  private identifier: string
  private os: string
  private browser: string
  private prefix: string | undefined
  private log_level: (typeof LOG_LEVELS)[LOG_LEVEL]

  constructor(options: LoggerOptions = {}) {
    options = {...defaultLoggerOptions, ...options};
    this.identifier = options.identifier!
    this.method = options.method!
    this.url = options.url!
    this.os = options.os!
    this.browser = options.browser!
    this.log_level = LOG_LEVELS[options.log_level as LOG_LEVEL] ?? LOG_LEVELS['debug']
    this.prefix = this.buildPrefix()
  }
  /**
   * Sets the identifier for the logger instance.
   *
   * This method updates the `identifier` property of the logger instance and rebuilds the `prefix` string.
   * If the `identifier` parameter is `undefined`, it sets the `identifier` to an empty string.
   *
   * @param identifier - The new identifier for the logger instance.
   *
   * @returns {void}
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * logger.setIdentifier('my-custom-identifier');
   * console.log(logger.toString()); // Output: "os browser GET URL/ -- my-custom-identifier"
   * ```
   */
  setIdentifier(identifier: string | undefined): void {
    this.identifier = identifier || ''
    this.prefix = this.buildPrefix()
  }
    /**
   * Sets the URL for the logger instance.
   *
   * This method updates the `url` property of the logger instance and rebuilds the `prefix` string.
   * If the `url` parameter is `undefined`, it sets the `url` to an empty string.
   *
   * @param url - The new URL for the logger instance.
   *
   * @returns {void}
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * logger.setURL('http://example.com');
   * console.log(logger.toString()); // Output: "os browser GET http://example.com -- identifier"
   * ```
   */
    setURL(url: string | undefined): void {
        this.url = url || ''
        this.prefix = this.buildPrefix()
      }
  /**
   * Constructs and returns the prefix string for log messages.
   *
   * The prefix string includes various properties such as OS, browser, method, URL, and identifier.
   * This prefix is used to identify the source of log messages.
   *
   * @returns {string} - The prefix string for log messages.
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * console.log(logger.buildPrefix()); // Output: "os browser GET URL/ -- identifier"
   * ```
   */
  private buildPrefix(): string {
    return `${this.os} ${this.browser} ${this.method} ${this.url} -- ${this.identifier}`
  }
  /**
   * Logs inspection messages with the specified log level.
   *
   * This method checks if the current log level is less than or equal to `LOG_LEVEL.INSPECT` before printing the logs.
   * If the log level is higher, the logs are not printed.
   *
   * @param logs - The log messages to be printed.
   *
   * @returns {void}
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * logger.inspect('Detailed system inspection...');
   * ```
   */
  inspect(...logs: any): void {
    if (this.log_level <= 0.5) //LOG_LEVELS['inspect'] = 0.5
      BaseLogger.print('inspect', `${this.prefix} : `, ...logs)
  }
  inspectWithPrefix(prefix: string, ...logs: any): void {
    if (this.log_level <= 0.5) //LOG_LEVELS['inspect'] = 0.5
      BaseLogger.print('inspect', `${prefix || this.prefix} : `, ...logs)
  }


  /**
   * Logs debug messages with the specified log level.
   *
   * This method checks if the current log level is less than or equal to `LOG_LEVEL.DEBUG` before printing the logs.
   * If the log level is higher, the logs are not printed.
   *
   * @param logs - The log messages to be printed.
   *
   * @returns {void}
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * logger.debug('This is a debug message');
   * ```
   */
  debug(...logs: any): void {
    if (this.log_level <= 1) //LOG_LEVELS['debug'] = 1
      BaseLogger.print('debug', `${this.prefix} : `, ...logs)
  }
  debugWithPrefix(prefix: string, ...logs: any): void {
    if (this.log_level <= 1) //LOG_LEVELS['debug'] = 1
      BaseLogger.print('debug', `${prefix || this.prefix} : `, ...logs)
  }
  /**
   * Logs information messages with the specified log level.
   *
   * @remarks
   * This method checks if the current log level is less than or equal to `LOG_LEVEL.INFO` before printing the logs.
   * If the log level is higher, the logs are not printed.
   *
   * @param logs - The log messages to be printed.
   *
   * @returns {void}
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * logger.info('This is an information message');
   * ```
   */
  info(...logs: any): void {
    if (this.log_level <= 2) //LOG_LEVELS['info'] = 2
      BaseLogger.print('info', `${this.prefix} : `, ...logs)
  }

  infoWithPrefix(prefix: string, ...logs: any): void {
    if (this.log_level <= 2) //LOG_LEVELS['info'] = 2
      BaseLogger.print('info', `${prefix || this.prefix} : `, ...logs)
  }

  /**
   * Logs warning messages with the specified log level.
   *
   * This method checks if the current log level is less than or equal to `LOG_LEVEL.WARN` before printing the logs.
   * If the log level is higher, the logs are not printed.
   *
   * @param logs - The log messages to be printed.
   *
   * @returns {void}
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * logger.warn('This is a warning message');
   * ```
   */
  warn(...logs: any): void {
    if (this.log_level <= 3) //LOG_LEVELS['warn'] = 3
      BaseLogger.print('warn', `${this.prefix} : `, ...logs)
  }
  /**
   * Logs error messages with the specified log level.
   *
   * This method checks if the current log level is less than or equal to `LOG_LEVEL.ERROR` before printing the logs.
   * If the log level is higher, the logs are not printed.
   *
   * @param logs - The log messages to be printed.
   *
   * @returns {void}
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * logger.error('This is an error message');
   * ```
   */
  error(...logs: any): void {
    if (this.log_level <= 4) //LOG_LEVELS['error'] = 4
      BaseLogger.print('error', `${this.prefix} : `, ...logs)
  }
  errorWithPrefix(prefix: string, ...logs: any): void {
    if (this.log_level <= 4) //LOG_LEVELS['error'] = 4
      BaseLogger.print('error', `${prefix || this.prefix} : `, ...logs)
  }
  
  /**
   * Prints log messages with the specified log level and timestamp.
   *
   * @remarks
   * This method is a private utility function used by the `BaseLogger` class to print log messages.
   * It takes the log level and any number of additional messages as parameters.
   * The log messages are formatted with the current date, environment, log level, and any additional messages.
   *
   * @param level - The log level (e.g., 'info', 'debug', 'warn', 'error').
   * @param message - The log messages to be printed.
   *
   * @returns {void}
   *
   * @example
   * ```typescript
   * BaseLogger.print('info', 'This is an information message');
   * ```
   */
  private static print(level: LOG_LEVEL, ...message: any): void {
    console.log(`${BaseLogger.utcDate()} ${BaseLogger.NODE_ENV} ${level}`, ...message)
  }
  /**
   * Return date as in UTC format.
   *
   * @returns {string}
   *
   * @example
   * ```typescript
   * BaseLogger.utcDate();
   * ```
   */
  private static utcDate(): string {
    const date = new Date()
    const year = date.getUTCFullYear();
    const month = String(date.getUTCMonth() + 1).padStart(2, '0');
    const day = String(date.getUTCDate()).padStart(2, '0');
    const hours = String(date.getUTCHours()).padStart(2, '0');
    const minutes = String(date.getUTCMinutes()).padStart(2, '0');
    const seconds = String(date.getUTCSeconds()).padStart(2, '0');
    return `${year}/${month}/${day} ${hours}:${minutes}:${seconds}`;
  }
  private static NODE_ENV: string = process.env.NODE_ENV!
  /**
   * Returns a string representation of the logger instance.
   *
   * The string representation includes the prefix, which is a combination of various properties such as OS, browser, method, URL, and identifier.
   *
   * @returns {string} - The string representation of the logger instance.
   *
   * @example
   * ```typescript
   * const logger = new BaseLogger();
   * console.log(logger.toString()); // Output: "os browser GET URL/ -- "
   * ```
   */
  toString(): string {
    return this.prefix || ''
  }
}

export function LoggerMixin<T extends Constructor<{}>>(Base: T, loggerOptions?: LoggerOptions) {
  return class extends Base {
    _logger: BaseLogger;
    _loadedLogger: boolean;
    constructor(...args: any[]) {
      super(...args);
      if (loggerOptions) {
        this._logger = new BaseLogger(loggerOptions);
        this._loadedLogger = true;
      }
    }
    loadLogger(loggerOptions: LoggerOptions) {
      if (!this._loadedLogger) {
        this._logger = new BaseLogger(loggerOptions);
        this._loadedLogger = true;
      }
    }
    setIdentifier(identifier: string | undefined): void {
      this._logger.setIdentifier(identifier);
    }
    info(...logs: any): void {
      this._logger.info(...logs);
    }
    warn(...logs: any): void {
      this._logger.warn(...logs);
    }
    debug(...logs: any): void {
      this._logger.debug(...logs);
    }
    error(...logs: any): void {
      this._logger.error(...logs);
    }
    toString(): string {
      return this._logger.toString();
    }

  };
}

type LoggerOptions = {
  method?: string
  url?: string
  identifier?: string
  os?: string
  browser?: string
  log_level?: LOG_LEVEL
}
const defaultLoggerOptions: LoggerOptions = {
  method: "GET",
  identifier: "",
  url: "URL/",
  os: "os",
  browser: "browser",
  log_level: process.env.LOGGING_LEVEL as LOG_LEVEL | 'debug'
}
