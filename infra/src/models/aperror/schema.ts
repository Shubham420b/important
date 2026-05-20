export const aperror = {
    errorId: {
        type: 'number',
        default: 1
    },
    infraItemId: {
        type: 'number',
        default: 1
    },
    venueId: {
        type: 'number',
        default: 1
    },

    macAddress: {
        type: 'string',
        default: '233443325665'
    },
    date: {
        type: 'string',
        format: 'date-time'
    },
    errorCode: {
        type: 'string',
        default: 'No Cert Found'
    },
    description: {
        type: 'string',
        default: 'No certificates found'
    },
    infraName: {
        type: 'string',
        default: 'AP-1'
    }
}
