/*
- Telemtery Infra APIs
*/
import { BindingScope, inject, injectable } from '@loopback/core';
import { BaseLogger } from '../../../logging';
import { DbDataSource, ReaderDbDataSource } from '../../../datasources';
import { ApiKeyFieldSelector } from './api-key-field-selector';
import { CipherHandler, UtilBindings } from '../../../components/util';

@injectable({ scope: BindingScope.SINGLETON })
export class ApiKeyFlatGrid extends BaseLogger {
    constructor(
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject(UtilBindings.CIPHER_HANDLER) private cipher: CipherHandler,
        @inject("services.api-key-field-selector") private apiKeyFieldSelector: ApiKeyFieldSelector,
    ) {
        super({ identifier: 'api-key-flat-grid' })
    }


    async getApiKeys(params: any) {
        let { orgId, mspId, topMspId, offset, limit, columns, order, orderBy, identityId } = params


        if (!columns?.includes(orderBy))
            orderBy = 'Name';
        const apiKeyRelationJoins = ['join org_cte on (org_cte.org_id = apikeys.org_id)'];
        const apiKeyEssentialFieldsSet = new Set(this.apiKeyFieldSelector.ApiKeyEssentialFields);
        const apiKeyAggregationMap = this.apiKeyFieldSelector.ApiKeyAggregationMap;
        const apiKeyColumnAliasMap = this.apiKeyFieldSelector.ApiKeyColumnAliasMap;
        const apiKeyEnrichedFieldsSet = new Set([...apiKeyEssentialFieldsSet]);
        const apiKeyFilterSet: Set<string> = new Set<string>(['apikeys.is_active = true']);

        columns.reduce((acc: string[], column: string) => {
            const columnMapping = this.apiKeyFieldSelector.ApiKeyAttrColumnMap[column];
            if (columnMapping) {
                return acc.concat(columnMapping);
            }
            return acc;
        }, []).forEach(apiKeyEssentialFieldsSet.add, apiKeyEssentialFieldsSet);


        let orderApiKeyQuery = this.apiKeyFieldSelector.ApiKeySortColumnMap[orderBy]
            .map((field: string) => `${field} ${order}`).join(', ');
        if(orderBy != 'Name'){
            orderApiKeyQuery += ', lower(apikeys.name) asc';
        }
        var offsetLimitQuery = `offset ${offset} limit ${limit}`

        apiKeyFilterSet.delete('');
        const orgCTE: string = (() => { 
            let orgCTEWhereQuery = `org_id = ${orgId}`;
            // if(orgId == topMspId){
            //     orgCTEWhereQuery = `top_msp_id = ${topMspId}`;
            // }else if(orgId == mspId){
            //     orgCTEWhereQuery = `msp_id = ${mspId}`;
            // }else{
            //     orgCTEWhereQuery = `org_id = ${orgId}`;
            // }
            if (columns.includes('Organization'))
                return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" where ${orgCTEWhereQuery} and is_active = true and org_type_id != 4)`;
            return `org_cte as (select org_id from "Organization" where ${orgCTEWhereQuery} and is_active = true and org_type_id != 4)`;
        })();

        const cteList = [orgCTE];
        apiKeyEssentialFieldsSet.forEach(apiKeyEnrichedFieldsSet.add, apiKeyEnrichedFieldsSet);
        const viewApiKeyFieldsArr: string[] = this.apiKeyFieldSelector.buildFields(apiKeyEnrichedFieldsSet, apiKeyAggregationMap)
        const selectApiKeyFieldsArr: string[] = this.apiKeyFieldSelector.buildFields(apiKeyEnrichedFieldsSet, apiKeyColumnAliasMap)


        const mainQuery = `with
            ${cteList.filter((it: string) => it).join(', \n')},
            apikey_result as (select ${viewApiKeyFieldsArr.join(', ')} from "APIKey" apikeys 
                    ${apiKeyRelationJoins.join(' \n')}
                    ${apiKeyFilterSet.size ? `where ${Array.from(apiKeyFilterSet).join(' and ')}` : ''} 
                    order by ${orderApiKeyQuery} nulls last
                    ${offsetLimitQuery})
                select ${selectApiKeyFieldsArr.join(', ')} from apikey_result
                `

       // console.log(`Query: ${mainQuery}`);
        const res = await this.readerDataSource.execute(mainQuery);
        if(columns.includes('Token')){
            return res.map((key:any) => {
                key.token = this.cipher.getDecryptedAPIKey(key.token, identityId);
                return key;
            })
        }
        return res
    }

}