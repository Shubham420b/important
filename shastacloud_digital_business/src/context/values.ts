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
   * A regular expression or a custom test function to validate the environment variable value.
   * Optional.
   */
  fieldRegex?: RegExp | {test: Function}

  /**
   * An object specifying the mandatory environment variables that should be present when this variable is set.
   * Optional.
   */
  mandatory?: {[attribute: string]: string[]}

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
export const ENV_VALUES: {[attribute: string]: ENV_INFO} = {

  // Environment configuration
  'NODE_ENV': {description: 'Environment of the application\n'},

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
  'PUBLIC_FOLDER': {description: 'Public Bucket folder name to store files'},
  'TICKET_FOLDER': {description: 'Private bucket folder name to store files'},
  'UPLOAD_BUCKET': {description: 'Private bucket to store asb files uploaded\n'},

  // Internal services configuration
  'PORT': {
    description: 'Listening port, range [1,...]\n',
    defaultValue: '5008',
    regex: /^[1-9]\d*$/gm
  },
  'BASE_URL': {description: 'Base url of the current micro service\n'},
  'ORG_URL': {description: 'Org service base url\n'},
  'FIRMWARE_URL': {description: 'Firmware service base url\n'},
  'INFRA_URL': {description: 'Infra service base url\n'},
  'TICKET_BASEURL': {description: 'Freshdesk api base url\n'},
  'FRESHDESK_URL': {description: 'Freshdesk url\n'},
  'API_GATEWAY_URL': {description: 'API gateway base url to be added in Freshdesk'},
  'TOKEN_SECRET_KEY': {description: 'Access token to access micro services api internally\n'},

  // Swagger configuration
  'SWAGGER_USER': {description: 'Swagger user for accessing swagger docs for this micro service. this is use by developers only\n'},
  'SWAGGER_PASSWORD': {description: 'Swagger password for accessing swagger docs for this micro service. this is use by developers only\n'},

  // Tip configuration
  'TIP_AUTH_URL': {
    description: 'Tip authentication url\n',
    optional: ['CGW_ENABLED'],
    test: (items: string[], envs: {[attribute: ENV]: string}) => items.every((val: string) => envs[val] == 'true')
  },
  'TIP_GATEWAY_URL': {
    description: 'Tip gateway url\n',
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

  // Logging configuration
  'LOGGING_LEVEL': {
    description: "Logging level, 'debug', 'info', 'warn', 'error', 'fatal', 'off'\n",
    regex: /^(debug|info|warn|error|fatal|off)$/,
    defaultValue: 'debug', // default debug
  },

  // Env variables to be given for Freshdesk
  'WEB_ENV': {description: 'Web UI url substring to be added in Freshdesk'},
  'ENVIRONMENT': {description: 'Environment custom variable to be added in Freshdesk'},

  //Freshdesk tokens
  'FRESHDESK_API_KEY_TOKEN': {description: 'Freshdesk api key token'},
  'WEBHOOK_SECRET_KEY': {description: 'Freshdesk webhook token'},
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

  //FQDN variables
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

  'FQDN_[A-Z]*_ASB_SERVER': {
    description: 'FQDN ASB Server\n',
    fieldRegex: /^FQDN_[A-Z]*_ASB_SERVER$/gm,
    regex: /^(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z]{2,}$/
  },

  'FQDN_[A-Z]*_ASB_PORT': {
    description: 'FQDN ASB Port\n',
    fieldRegex: /^FQDN_[A-Z]*_ASB_PORT$/gm,
    regex: /^(?:[1-9][0-9]{0,3}|[1-5][0-9]{4}|6[0-4][0-9]{3}|65[0-4][0-9]{2}|655[0-2][0-9]|6553[0-5])$/
  },

  // CGW ASB upload parameter supported version
  'CGW_ASB_PUT_AP_VERSION': {
    description: "Firmware version enabling ASB PUT upload for Access Point\n",
    regex: /^(?:none|\d+(?:\.\d+)*(?:\.\.\d+)?(?:-[A-Z]{2})?)$/,
    defaultValue: 'none'
  },

  'CGW_ASB_PUT_SWITCH_VERSION': {
    description: "Firmware version enabling ASB PUT upload for Switch\n",
    regex: /^(?:none|\d+(?:\.\d+)*(?:\.\.\d+)?(?:-[A-Z]{2})?)$/,
    defaultValue: 'none'
  },

  'FASTLY_URL': {description: 'Fastly url for asb upload and download\n'},
}
