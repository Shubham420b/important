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
     * A regular expression or a custom test function to validate the environment variable field.
     * Optional.
     */
    fieldRegex?: RegExp | { test: Function }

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
    'DB_HOST': { description: 'PostgreSQL database host\n' },
    'DB_NAME': { description: 'PostgreSQL database name\n' },
    'DB_PORT': { description: 'PostgreSQL database port\n' },
    'DB_USER': { description: 'PostgreSQL database username\n' },
    'DB_PASSWORD': { description: 'PostgreSQL database password\n' },
    'DB_SSL': {
        description: "PostgreSQL database SSL, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
    },
    'READER_DB_HOST': { description: 'PostgreSQL reader database host\n' },
    'READER_DB_NAME': { description: 'PostgreSQL reader database name\n' },
    'READER_DB_PORT': { description: 'PostgreSQL reader database port\n' },
    'READER_DB_USER': { description: 'PostgreSQL reader database username\n' },
    'READER_DB_PASSWORD': { description: 'PostgreSQL reader database password\n' },
    'READER_DB_SSL': {
        description: "PostgreSQL reader database SSL, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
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
    'RETENTION_KEY': {
        description: "Retention Key for setting retention of a kafka topic\n",
        defaultValue: 'retention.ms'
    },
    'NUM_PARTITIONS': {
        description: "Number of Partitions of a kafka topic, range [1,100]\n",
        defaultValue: '1',
        regex: /^[1-9][0-9]?$|^100$/gm
    },
    'REPLICATION_FACTOR': {
        description: "Replication factor, range [1,12]\n",
        defaultValue: '1',
        regex: /^([1-9]|1[0-2])$/gm // 1 to 12
    },
    'RETENTION_PERIOD_MS': {
        description: "Retenion period of a kafka topic in milliseconds, range [60000, 604800000]\n",
        defaultValue: '3600000',
        regex: { test: (value: string) => parseInt(value, 10) <= 604800000 && parseInt(value, 10) >= 60000 }
    },
    'KAFKA_CONSUMER_ENABLED': {
        description: "Control consumer disable for Kafka, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
        defaultValue: 'true'
    },
    'KAFKA_TOPIC_MANAGE_ENABLED': {
        description: "Control kafka topic manage for Kafka, values 'true' | 'false'\n",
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
    'PUBLIC_BUCKET': { description: 'Public common bucket to store and access files\n' },
    'FIRMWARE_BUCKET': { description: 'Public firmware bucket to store and access files\n' },
    'ORG_FOLDER': {
        description: 'Folder to store organization logo files on S3\n',
        defaultValue: 'organization'
    },
    'IDENTITY_FOLDER': {
        description: 'Folder to store identity logo files on S3\n',
        defaultValue: 'identity'
    },
    // Internal services configuration
    'PORT': {
        description: 'Listening port, range [1,...]\n',
        defaultValue: '5002',
        regex: /^[1-9]\d*$/
    },
    'BASE_URL': { description: 'Base url of the current micro service\n' },
    'BILLING_URL': { description: 'Billing service url\n' },
    'TELEMETRY_URL': { description: 'Telemetry service url\n' },
    'FIRMWARE_URL': { description: 'Firmware service url\n' },
    'TOKEN_SECRET_KEY': { description: 'Access token to access micro services api internally\n' },

    // API Gateway configuration
    'API_GATEWAY_URL': { description: 'AWS api gateway base url\n' },

    // AWS SES configuration
    'SES_CONFIG_SET': { description: 'SES config set for email boune handling\n' },

    // Multi auth0 tenants
    'AUTH0_TENANT_[A-Z]*_AUDIENCE': {
        description: 'Auth0 audience, Identifier for Auth0 API application\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_AUDIENCE$/gm
    },
    'AUTH0_TENANT_[A-Z]*_DOMAIN': {
        description: 'Auth0 domain, use default domain, no custom domain needed here\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_DOMAIN$/gm
    },
    'AUTH0_TENANT_[A-Z]*_ISSUER': {
        description: 'Auth0 issuer, if you have setup custom domain at auth0 then use the custom domain here\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_ISSUER$/gm
    },
    'AUTH0_TENANT_[A-Z]*_CONNECTION': {
        description: 'Auth0 default database connection name\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_CONNECTION$/gm
    },
    'AUTH0_TENANT_[A-Z]*_CONNECTION_ID': {
        description: 'Auth0 default database connection id\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_CONNECTION_ID$/gm
    },
    'AUTH0_TENANT_[A-Z]*_MGMT_CLIENT_ID': {
        description: 'Auth0 machine to machine application client id\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_MGMT_CLIENT_ID$/gm
    },
    'AUTH0_TENANT_[A-Z]*_MGMT_CLIENT_SECRET': {
        description: 'Auth0 machine to machine application client secret\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_MGMT_CLIENT_SECRET$/gm
    },
    'AUTH0_TENANT_[A-Z]*_ROOT_ORG_ID': {
        description: 'Auth0 Tenant root org id\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_ROOT_ORG_ID$/gm,
        regex: /^[1-9]\d*$/
    },
    'AUTH0_TENANT_[A-Z]*_ROOT_ORG': {
        description: 'Auth0 Tenant root org\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_ROOT_ORG$/gm
    },
    'AUTH0_TENANT_[A-Z]*_WEB_HOST': {
        description: 'Auth0 Tenant Web Host\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_WEB_HOST$/gm
    },
    'AUTH0_TENANT_[A-Z]*_ROOT_ORG_TYPE_ID': {
        description: 'Auth0 Tenant root org type id\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_ROOT_ORG_TYPE_ID$/gm,
        regex: /^(1|2)$/
    },
    'AUTH0_TENANT_[A-Z]*_SOURCE_EMAIL': {
        description: 'Auth0 Tenant Source Email address\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_SOURCE_EMAIL$/gm,
        regex: /^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/
    },
    'AUTH0_TENANT_[A-Z]*_SUPPORT_EMAIL': {
        description: 'Auth0 Tenant Support Email address\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_SUPPORT_EMAIL$/gm,
        regex: /^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/
    },
    'AUTH0_TENANT_[A-Z]*_SALES_EMAIL': {
        description: 'Auth0 Tenant Sales Email address\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_SALES_EMAIL$/gm,
        regex: /^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/
    },
    'AUTH0_TENANT_[A-Z]*_QUOTE_BCC_EMAIL': {
        description: 'Auth0 Tenant Quote BCC Email address\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_QUOTE_BCC_EMAIL$/gm,
        regex: /^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/
    },
    
    'AUTH0_TENANT_[A-Z]*_COMMON_TEXT':{
        description: 'Auth0 Tenant Common text\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_COMMON_TEXT$/gm      
    },
    'AUTH0_TENANT_[A-Z]*_COMMON_IMAGE_URL_STRING':{
        description: 'Auth0 Tenant Common imgage prefix\n',
        fieldRegex: /^AUTH0_TENANT_[A-Z]*_COMMON_IMAGE_URL_STRING$/gm      
    },
    // Swagger configuration
    'SWAGGER_BASEPATH': { description: 'Swagger hub base url for accessing swagger docs for all services\n' },
    'SWAGGER_API_KEY': { description: 'Swagger API key for accessing swagger docs for all services\n' },
    'SWAGGER_VERSION': { description: 'Current active Swagger version for api docs\n' },
    'SWAGGER_USER': { description: 'Swagger user for accessing swagger docs for this micro service. this is use by developers only\n' },
    'SWAGGER_PASSWORD': { description: 'Swagger password for accessing swagger docs for this micro service. this is use by developers only\n' },

    // Websocket configuration
    'WEB_SOCKET_NAMESPACE': {
        description: 'Endpoint namespace mapping for websocket\n',
        defaultValue: 'event'
    },

    // Crypto hash configuration
    'AES_IV': { description: 'AES encryption\n' },
    'AES_KEY': { description: 'AES key\n' },

    // Google maps configuration
    'GOOGLE_DYNAMIC_API_KEY': { description: 'Google dyanimc api key for accessing google maps api\n' },
    'GOOGLE_STATIC_API_KEY': { description: 'Google static api key for accessing google maps api\n' },
    'GOOGLE_MAPS_API_URL': { description: 'Google maps api URL for accessing google maps api\n' },

    // Tip configuration
    'TIP_AUTH_URL': {
        description: 'Tip authentication url\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: { [attribute: ENV]: string }) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_PROV_URL': {
        description: 'Tip provision url\n',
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
        regex: /^(debug|info|warn|error|fatal|off)$/,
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
        regex: /^[1-9]\d*$/
    },

    'FIREBASE_ACCOUNT_TYPE': {
        description: 'Specifies the type of Firebase account\n',
    },

    'FIREBASE_PROJECT_ID': {
        description: 'The unique identifier of the Firebase project\n',
    },

    'FIREBASE_PVT_KEY_ID': {
        description: 'The ID of the private key used for authentication\n',
    },

    'FIREBASE_PVT_KEY': {
        description: 'The private key for Firebase account authentication\n',
    },

    'FIREBASE_CLIENT_EMAIL': {
        description: 'The account email for Firebase authentication\n',
    },

    'FIREBASE_CLIENT_ID': {
        description: 'The unique client ID associated with the Firebase account\n',
    },

    'FIREBASE_AUTH_URI': {
        description: 'The URI used for Firebase authentication.\n',
    },

    'FIREBASE_TOKEN_URI': {
        description: 'The URI for retrieving OAuth tokens\n',
    },

    'FIREBASE_AUTH_CERT_URL': {
        description: "The URL for Google's public certs to verify ID tokens\n",
    },

    'FIREBASE_CLIENT_CERT_URL': {
        description: "The URL for the Firebase account's public certificate\n",
    },

    'FIREBASE_UNIV_DOMAIN': {
        description: 'The Firebase service domain\n',
    },

    //Error handling counter
    'ERROR_EXCEPTION_THRESHOLD': {
        description: 'Maximum number of exception and rejection to be handled before exit\n',
        defaultValue: '100',
        regex: /^(-1|[1-9]\d*)$/gm
    }

}