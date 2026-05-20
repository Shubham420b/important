import { injectable, BindingScope } from "@loopback/core";
import { BaseSelector } from "../utility/base-selector";

@injectable({ scope: BindingScope.SINGLETON })
export class ApiKeyFieldSelector extends BaseSelector {
    constructor() {
        super()
    }

    public readonly ApiKeyEssentialFields: string[] = ['api_id', 'org_id', 'name','enabled'];
    public readonly ApiKeyAggregationMap: object = {
        'org_id': 'apikeys.org_id',
    }

    public readonly ApiKeyColumnAliasMap: object = {
        'api_id': 'api_id::text as "apiId"',
        'org_id': 'org_id as "orgId"',
        'expired_at': 'expired_at as "expiredAt"',
        'created_at': 'created_at as "createdAt"',
        'updated_at': 'updated_at as "updatedAt"',
        'org_name': 'org_name as "orgName"',
        'org_type_id': 'org_type_id as "orgTypeId"',
    }

    public readonly ApiKeyAttrColumnMap: { [attribute: string]: string[] } = (() => {
        const key_value = {
            'Enabled': ['enabled'],
            'ExpiredAt': ['expired_at'],
            'CreatedAt': ['created_at'],
            'UpdatedAt': ['updated_at'],
            'Token': ['token'],
            'Name': ['name'],
            'Description': ['description'],
            'Organization': ['org_name','org_type_id'],
        };
    
        // Create and return a Proxy to handle missing attributes gracefully
        return new Proxy<{ [attribute: string]: string[] }>(key_value, {
            get: (obj: { [attribute: string]: string[] }, prop: string): string[] => {
                return (prop in obj ? obj[prop] : []) as string[];
            }
        });
    })();

    public readonly ApiKeySortColumnMap: { [attribute: string]: string[] } = (() => {
        // Key-value mapping of attributes to SQL sort expressions
        const key_value: { [attribute: string]: string[] } = {
            'Name': ['lower(name)'],
            'ExpiredAt': ['expired_at'],
            'CreatedAt': ['created_at'],
            'UpdatedAt': ['updated_at'],
            'Enabled': ['enabled'],
            'Description': ['lower(description)'],
            'Organization': ['lower(org_name)'],
        };
    
        // Create and return a Proxy to handle missing attributes gracefully
        return new Proxy<{ [attribute: string]: string[] }>(key_value, {
            get: (obj: { [attribute: string]: string[] }, prop: string): string[] => {
                return (prop in obj ? obj[prop] : []) as string[];
            }
        });
    })();
}