export const modelMismatch = {
    infraItemId: {
        type: 'number',
        default: 1,
    },
    reportedModel: {
        type: 'string'
    },
    suggestedInfraTypeId: {
        type: 'number',
        default: null,
    },
    detectedAt: {
        type: 'string',
        format: 'date-time',
    },
};
