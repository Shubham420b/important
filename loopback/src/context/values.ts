export type ENV = keyof typeof ENV_VALUES

/**
 * Represents the configuration information for an environment variable.
 *
 * @remarks
 * This interface is used to define the structure of the `ENV_INFO` object, which contains detailed information
 * about each environment variable used in the application.
 *
 * @interface
 */
export interface ENV_INFO {
    /**
     * A brief description of the environment variable.
     */
    description: string

    /**
     * A regular expression or a custom test function to validate the environment variable value.
     * Optional.
     */
    regex?: RegExp | { test: Function }

    /**
     * An object specifying the mandatory environment variables that should be present when this variable is set.
     * Optional.
     */
    mandatory?: { [attribute: string]: string[] }
    /**
     * An array specifying the optional environment variables that should be present when this variable is not set.
     * Optional.
     */
    optional?: string[]
    /**
     * The default value for the environment variable if it is not provided.
     * Optional.
     */
    defaultValue?: string

    /**
     * A custom test function to validate the environment variable value.
     * Optional.
     */
    test?: Function
}
export const ENV_VALUES: { [attribute: string]: ENV_INFO } = {

    // Environment configuration
    'NODE_ENV': { description: 'Environment of the application\n' },

    // Database configuration
    'DB_HOST_MASTER': { description: 'PostgreSQL database host\n' },
    'DB_NAME_MASTER': { description: 'PostgreSQL database name\n' },
    'DB_PORT_MASTER': { description: 'PostgreSQL database port\n' },
    'DB_USER_MASTER': { description: 'PostgreSQL database username\n' },
    'DB_PASSWORD_MASTER': { description: 'PostgreSQL database password\n' },

    // Database configuration
    'DB_HOST': { description: 'PostgreSQL database host\n' },
    'DB_NAME': { description: 'PostgreSQL database name\n' },
    'DB_PORT': { description: 'PostgreSQL database port\n' },
    'DB_USER': { description: 'PostgreSQL database username\n' },
    'DB_PASSWORD': { description: 'PostgreSQL database password\n' },
    'DB_SSL': {
        description: "PostgreSQL database SSL, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
    },
    'TIMESCALE_DB': {
        description: "Set timescale DB true/false\n",
        regex: /^(false|true)$/,
        defaultValue: 'false'
    },

    // Kafka configuration
    'KAFKA_TYPE': {
        description: "Kafka Type, values 'msk' | 'kafka', If you are using 'MSK_CLUSTER_ARN' then set this to 'msk' or if 'KAFKA' then set 'kafka'\n",
        regex: /^(msk|kafka)$/,
        mandatory: { 'msk': ['MSK_CLUSTER_ARN'], 'kafka': ['KAFKA'] },
        test: (items: string[], envs: { [attribute: ENV]: string }) => items.every((val: string) => envs[val])
    },
    'MSK_CLUSTER_ARN': {
        description: "Amazon managed streaming cluster ARN, If you are using 'MSK_CLUSTER_ARN' then no need to specify this\n",
        optional: ['KAFKA'],
        test: (items: string[], envs: { [attribute: ENV]: string }) => items.every((val: string) => envs[val])
    },
    'KAFKA': {
        description: "Kafka cluster URL, If you are using 'MSK_CLUSTER_ARN' then no need to specify this\n",
        optional: ['MSK_CLUSTER_ARN'],
        test: (items: string[], envs: { [attribute: ENV]: string }) => items.every((val: string) => envs[val])
    },
    'KAFKA_SSL': {
        description: "Secure Sockets Layer (SSL) for Kafka, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
    },
    'KAFKA_CONSUMER_ENABLED': {
        description: "Control consumer disable for Kafka, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
        defaultValue: 'true'
    },

    // Redis configuration
    'REDIS_URL': { description: 'Redis URL\n' },
    'CACHE_TYPE': {
        description: "Cache Type for Redis, values 'aws_elasticache' | 'redis'\n",
        regex: /^(aws_elasticache|redis)$/,
    },
    'REDIS_ENABLED': {
        description: "Control client disable for Redis, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
        defaultValue: 'true'
    },

    // S3 configuration
    'REGION': { description: 'AWS region for S3 and SES\n' },
    'BUCKET': { description: 'Private common bucket to store and access files\n' },
    'INFRA_FOLDER': {
        description: 'Folder to store infrastructure files on S3\n',
        defaultValue: 'infrastructure'
    },
    // Internal services configuration
    'PORT': {
        description: 'Listening port, range [1,...]\n',
        defaultValue: '5002',
        regex: /^[1-9]\d*$/gm
    },
    'BASE_URL': { description: 'Base url of the current micro service\n' },
    'ORG_URL': { description: 'Org service base url\n' },
    'INFRA_URL': { description: 'Infrastructure service base url\n' },
    'SUPPORT_URL': { description: 'Support service base url\n' },
    'BILLING_URL': { description: 'Billing service base url\n' },
    'FIRMWARE_URL': { description: 'Firmware service base url\n' },
    'NETWORK_URL': { description: 'Network service base url\n' },
    'ACCESS_URL': { description: 'Access service base url\n' },
    'TOKEN_SECRET_KEY': { description: 'Access token to access micro services api internally\n' },

    // Swagger configuration
    'SWAGGER_USER': { description: 'Swagger user for accessing swagger docs for this micro service. this is use by developers only\n' },
    'SWAGGER_PASSWORD': { description: 'Swagger password for accessing swagger docs for this micro service. this is use by developers only\n' },

    // Crypto hash configuration
    'AES_IV': { description: 'AES encryption\n' },
    'AES_KEY': { description: 'AES key\n' },

    // Tip configuration
    'TIP_AUTH_URL': {
        description: 'Tip authentication url\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: { [attribute: ENV]: string }) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_GATEWAY_URL': {
        description: 'Tip gateway url\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: { [attribute: ENV]: string }) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_USERID': {
        description: 'Tip user id\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: { [attribute: ENV]: string }) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_PASSWORD': {
        description: 'Tip password\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: { [attribute: ENV]: string }) => items.every((val: string) => envs[val] == 'true')
    },
    // Logging configuration
    'LOGGING_LEVEL': {
        description: "Logging level, 'debug', 'info', 'warn', 'error', 'fatal', 'off'\n",
        regex: /^(debug|info|warn|error|fatal|off|inspect)$/,
        defaultValue: 'debug', // default debug
    },
    // CGW flag
    'CGW_ENABLED': {
        description: "Control CGW enable or disable check, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
        defaultValue: 'false'
    },
    // Session expiry of authentication token
    'SESSION_EXPIRY': {
        description: 'Session expiry of authentication token in seconds, range [1,...]\n',
        defaultValue: '1800',
        regex: /^[1-9]\d*$/gm
    },
    //Error handling counter
    'ERROR_EXCEPTION_THRESHOLD': {
        description: 'Maximum number of exception and rejection to be handled before exit\n',
        defaultValue: '100',
        regex: /^(-1|[1-9]\d*)$/gm
    }
}