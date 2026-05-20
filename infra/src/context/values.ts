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
    regex?: RegExp | {test: Function}

    /**
     * A regular expression or a custom test function to validate the environment variable field.
     * Optional.
     */
    fieldRegex?: RegExp | {test: Function}

    /**
     * An object specifying the mandatory environment variables that should be present when this variable is set.
     * Optional.
     */
    mandatory?: {[attribute: string]: string[]}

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

    /**
       * An array specifying the optional environment variables that should be present when this variable is not set.
       * Optional.
       */
    optional?: string[]
}
export const ENV_VALUES: {[attribute: string]: ENV_INFO} = {

    // Environment configuration
    'NODE_ENV': {description: 'Environment of the application\n'},

    'CGW_ENABLED': {
        description: "Control CGW enable or disable check, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
        defaultValue: 'false'
    },

    // Database configuration
    'DB_HOST': {description: 'PostgreSQL database host\n'},
    'DB_NAME': {description: 'PostgreSQL database name\n'},
    'DB_PORT': {description: 'PostgreSQL database port\n'},
    'DB_USER': {description: 'PostgreSQL database username\n'},
    'DB_PASSWORD': {description: 'PostgreSQL database password\n'},
    'DB_SSL': {
        description: "PostgreSQL database SSL, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
    },
    'READER_DB_HOST': {description: 'PostgreSQL reader database host\n'},
    'READER_DB_NAME': {description: 'PostgreSQL reader database name\n'},
    'READER_DB_PORT': {description: 'PostgreSQL reader database port\n'},
    'READER_DB_USER': {description: 'PostgreSQL reader database username\n'},
    'READER_DB_PASSWORD': {description: 'PostgreSQL reader database password\n'},
    'READER_DB_SSL': {
        description: "PostgreSQL reader database SSL, values 'true' | 'false'\n",
        regex: /^(false|true)$/,
    },
    // Kafka configuration
    'KAFKA_TYPE': {
        description: "Kafka Type, values 'msk' | 'kafka', If you are using 'MSK_CLUSTER_ARN' then set this to 'msk' or if 'KAFKA' then set 'kafka'\n",
        regex: /^(msk|kafka)$/,
        mandatory: {'msk': ['MSK_CLUSTER_ARN'], 'kafka': ['KAFKA']},
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val])
    },
    'MSK_CLUSTER_ARN': {
        description: "Amazon managed streaming cluster ARN, If you are using 'MSK_CLUSTER_ARN' then no need to specify this\n",
        optional: ['KAFKA'],
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val])
    },
    'KAFKA': {
        description: "Kafka cluster URL, If you are using 'MSK_CLUSTER_ARN' then no need to specify this\n",
        optional: ['MSK_CLUSTER_ARN'],
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val])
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

    // S3 configuration
    'REGION': {description: 'AWS region for S3 and SES\n'},
    'BUCKET': {description: 'Private common bucket to store and access files\n'},
    'PUBLIC_BUCKET': {description: 'Public common bucket to store and access files\n'},

    // Internal services configuration
    'PORT': {
        description: 'Listening port, range [1,...]\n',
        defaultValue: '5004',
        regex: /^[1-9]\d*$/gm
    },
    'BASE_URL': {description: 'Base url of the current micro service\n'},
    'ORG_URL': {description: 'Organization service url\n'},
    'TELEMETRY_URL': {description: 'Telemetry service url\n'},

    'TOKEN_SECRET_KEY': {description: 'Access token to access micro services api internally\n'},
    'INFRA_FOLDER': {
        description: 'Folder to store infrastructure image files on S3\n',
        defaultValue: 'infrastructure'
    },
    'THUMBNAIL_FOLDER': {
        description: 'Folder to store infrastructure logo files on S3\n',
        defaultValue: 'resized-infrastructure'
    },

    'FQDN_[A-Z]*_ROOT_ORG_ID': {
        description: 'Root org id\n',
        fieldRegex: /^FQDN_[A-Z]*_ROOT_ORG_ID$/gm,
        regex: /^[1-9]\d*$/
    },

    'FQDN_[A-Z]*_ROOT_ORG_TYPE_ID': {
        description: 'Root org type id\n',
        fieldRegex: /^FQDN_[A-Z]*_ROOT_ORG_TYPE_ID$/gm,
        regex: /^(1|2)$/
    },

    'FQDN_[A-Z]*_CERT_URL': {
        description: 'FQDN URL Certs\n',
        fieldRegex: /^FQDN_[A-Z]*_CERT_URL$/gm,
        regex: /^(?=.{1,253}$)(?:[a-zA-Z0-9](?:[a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z]{2,}$/
    },

    'FQDN_[A-Z]*_RTTY_URL': {
        description: 'FQDN RTTY URL\n',
        fieldRegex: /^FQDN_[A-Z]*_RTTY_URL$/gm,
        regex: /^(?=.{1,253}$)(?:[a-zA-Z0-9](?:[a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z]{2,}$/
    },

    'FQDN_[A-Z]*_RTTY_PORT': {
        description: 'FQDN RTTY PORT\n',
        fieldRegex: /^FQDN_[A-Z]*_RTTY_PORT$/gm,
        regex: /^[1-9]\d*$/
    },

    // Swagger configuration
    'SWAGGER_USER': {description: 'Swagger user for accessing swagger docs for this micro service. this is use by developers only\n'},
    'SWAGGER_PASSWORD': {description: 'Swagger password for accessing swagger docs for this micro service. this is use by developers only\n'},

    // Tip configuration
    'TIP_AUTH_URL': {
        description: 'Tip authentication url\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val] == 'true')

    },
    'TIP_PROV_URL': {
        description: 'Tip provision url\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_USERID': {
        description: 'Tip user id\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_PASSWORD': {
        description: 'Tip password\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_GATEWAY_URL': {
        description: 'Tip gateway url\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_FMS_URL': {
        description: 'Tip fms url\n',
        optional: ['CGW_ENABLED'],
        test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val] == 'true')
    },
    'TIP_CERT_URL': {description: 'Tip certificate url\n'},
    'TIP_CERT_USERID': {description: 'Tip cert user id\n'},
    'TIP_CERT_PASSWORD': {description: 'Tip cert password\n'},
    'TIP_CERT_REDIRECT': {description: 'Tip cert redirector\n'},
    'RTTY_TOKEN': {description: 'RTTY token\n'},

    'PKI_CDS_URL': {description: 'PKI CDS url\n'},
    'PKI_CERTAUTH_URL': {description: 'PKI CertAuth url\n'},
    'PKI_API_KEY': {description: 'PKI API key\n'},

    // Logging configuration
    'LOGGING_LEVEL': {
        description: "Logging level, 'debug', 'info', 'warn', 'error', 'fatal', 'off'\n",
        regex: /^(debug|info|warn|error|fatal|off)$/,
        defaultValue: 'debug', // default debug
    },
    // Session expiry of authentication token
    'SESSION_EXPIRY': {
        description: 'Session expiry of authentication token in seconds, range [1,...]\n',
        defaultValue: '1800',
        regex: /^[1-9]\d*$/gm
    },


    'FIRMWARE_URL': {description: 'Firmware service url\n'},
    'SUPPORT_URL': {description: 'Support service url\n'},
    'ACCESS_URL': {description: 'Access service url\n'},

    'SMART_RETRY_TOKEN': {
        description: "Token for Smart Retry lambda'\n",
    },
    // Crypto hash configuration
    'AES_IV': {description: 'AES encryption\n'},
    'AES_KEY': {description: 'AES key\n'},

    //Error handling counter
    'ERROR_EXCEPTION_THRESHOLD': {
        description: 'Maximum number of exception and rejection to be handled before exit\n',
        defaultValue: '100',
        regex: /^(-1|[1-9]\d*)$/gm
    },

    //MPSK config url
    'MPSK_READER': {description: 'MPSK Service reader url\n'},

    // SDK Migration configuration
    'SDK_MIGRATION_DEFAULT_PAGE_SIZE': {
        description: 'Default page size for SDK migration pagination, range [1,...]\n',
        defaultValue: '1000',
        regex: /^[1-9]\d*$/gm
    },

}
