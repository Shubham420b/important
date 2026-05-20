
export class BaseSelector {
    constructor(
    ) { }

    buildFields = (viewFields: Set<string>, viewFieldsDesc: any, excludeFields?: Set<string>) => {
        if (excludeFields && excludeFields.size) {
          return Array.from(viewFields).filter((it: string) => !excludeFields.has(it)).map((it: string) => viewFieldsDesc[it] || it);
        }
        return Array.from(viewFields).map((it: string) => viewFieldsDesc[it] || it);
      }
    extractKey = (val: string, includeDoubleQuote: boolean = true) => {
        const keys = val.split('"');
        if (keys.length > 1) {
            return includeDoubleQuote ? `"${keys[1]}"` : keys[1];
        }
        return val;
    }
    transformKeysArr = (fields: string[], includeDoubleQuote: boolean = true) => {
        return fields.map((it: string) => this.extractKey(it, includeDoubleQuote))
    }
    // transform snakeCase to camelCase
    transformKeysObject = (obj: any, includeDoubleQuote: boolean = true) => {
        return Object.keys(obj).reduce((acc: any, val: any) => {
            acc[val] = this.extractKey(obj[val], includeDoubleQuote);
            return acc;
        }, {})
    }
    buildSelector = (params: {venueFields?: Set<string>, infraFields?: Set<string>, orgFields?: Set<string>, venueFieldsDesc?: object, infraFieldsDesc?: object, orgFieldsDesc?: object}) => {
        const { venueFields, infraFields, venueFieldsDesc, infraFieldsDesc, orgFields, orgFieldsDesc } = {venueFields: new Set(), infraFields: new Set(), orgFields: new Set(),infraFieldsDesc:{} as any, venueFieldsDesc:{} as any, orgFieldsDesc: {} as any, ...params}
        const combineArray: any[] = Array.from(new Set([...venueFields, ...infraFields, ...orgFields]));
        const resultFields: { venueFields: string[], infraFields: string[], orgFields: string[] } = { venueFields: [], infraFields: [], orgFields: [] }
        const orgKeyConverter: any = this.transformKeysObject(orgFieldsDesc);
        const venueKeyConverter: any = this.transformKeysObject(venueFieldsDesc);
        const infraKeyConverter: any = this.transformKeysObject(infraFieldsDesc);
        const castFields: any = this.getCastFields();
        return combineArray.reduce((acc: any, value: string) => {
            if (orgFields.has(value)) {
                acc.orgFields.push(orgFieldsDesc[value] || value)
            } else {
                acc.orgFields.push(`${castFields[value] || null} as ${infraKeyConverter[value] || venueKeyConverter[value] || value}`)
            }

            if (venueFields.has(value)) {
                acc.venueFields.push(venueFieldsDesc[value] || value)
            } else {
                acc.venueFields.push(`${castFields[value] || null} as ${infraKeyConverter[value] || orgKeyConverter[value] || value}`)
            }
            if (infraFields.has(value)) {
                acc.infraFields.push(infraFieldsDesc[value] || value)
            } else {
                acc.infraFields.push(`${castFields[value] || null} as ${venueKeyConverter[value] || orgKeyConverter[value] || value}`)
            }
            return acc;
        }, resultFields)
    }
    getCastFields = () => {
        return {
            'org_id': 'cast(null as int)',
            'org_type_id': 'cast(null as int)',
            'display_name': 'cast(null as text)',
            'org_name': 'cast(null as text)',

            'venue_id': 'cast(null as int)',
            'name': 'cast(null as text)',
            'venue_name': 'cast(null as text)',
            'parent_venue_id': 'cast(null as int)',
            'parent_path': 'cast(null as int[])',
            'org_path': 'cast(null as int[])',
            'venue_type': 'cast(null as int)',
            'leaf_node': 'cast(null as bool)',
            'onlineinfras': 'cast(null as int)',
            'offlineap': 'cast(null as int)',
            'offlineswitch': 'cast(null as int)',
            'ap_count': 'cast(null as int)',
            'switch_count': 'cast(null as int)',
            'totalinfras': 'cast(null as int)',
            'ticket': 'cast(null as int)',
            'alarm': 'cast(null as int)',
            'notification': 'cast(null as int)',
            'pendingtasks': `cast(null as int)`,
            'totaltasks': `cast(null as int)`,
            'highlighted': `cast(null as bool)`,
            'zone': 'cast(null as text)',
            'criticalalarm': 'cast(null as int)',
            'majoralarm': 'cast(null as int)',
            'minoralarm': 'cast(null as int)',
            'criticalalarmvenues': 'cast(null as int[])',
            'majoralarmvenues': 'cast(null as int[])',
            'minoralarmvenues': 'cast(null as int[])',

            'infra_item_id': 'cast(null as int)',
            'infra_display_name': 'cast(null as text)',
            'mac_address': 'cast(null as text)',
            'infra_category': 'cast(null as int)',
            'infra_type_id': 'cast(null as int)',
            'source_id': 'cast(null as int)',
            'last_status_at': 'cast(null as timestamp)',
            'speed_test_result': 'cast(null as jsonb)',
            'first_connected_at': 'cast(null as timestamp)',
            'private_ip': 'cast(null as text)',
            'public_ip': 'cast(null as text)',
            'ap_profile': 'cast(null as text)',
            'ap_profile_id': 'cast(null as int)',
            'switch_profile': 'cast(null as text)',
            'switch_profile_id': 'cast(null as int)',
            'rf_profile': 'cast(null as text)',
            'rf_profile_id': 'cast(null as int)',
            'radio_2g': 'cast(null as jsonb)',
            'radio_5g': 'cast(null as jsonb)',
            'radio_6g': 'cast(null as jsonb)',
            'type': 'cast(null as text)',
            'installed': 'cast(null as bool)',
            'photos': 'cast(null as bool)',
            'initialized': 'cast(null as bool)',
            'validated': 'cast(null as bool)',
            'serial_number': 'cast(null as text)',
            'asset_tag': 'cast(null as text)',

        }
    }
    

    private helper(key:string, root: any, parentPath: any, keyId: number, index: number): any {

        if (Array.isArray(root)) {
            var obj = root.find(function (it) {
                return it[key] === keyId && !it?.infraItemId
            })
            if (obj) {
                if (index == parentPath?.length) {
                    return obj;
                } else {
                    return this.helper(key, obj, parentPath, parentPath[index], index + 1);
                }
            }
            return obj;
        } else {

            if (root[key] == keyId && !root?.infraItemId) {
                if (index == parentPath?.length) {
                    return root;
                } else {
                    return this.helper(key, root?.children, parentPath, parentPath[index], index + 1);
                }
            } else {
                return this.helper(key, root?.children, parentPath, parentPath[index - 1], index);
            }
        }

    }

    private buildTree(key:string, obj: any, root: any, topVenueParentLength: number = 0) {
        var res = null;
        const parentPath = obj?.parentPath || [];
        if (!parentPath || parentPath?.length == topVenueParentLength) {
            root.push({ ...obj });
        } else {
            res = this.helper(key,root, parentPath, parentPath[topVenueParentLength], topVenueParentLength + 1);
            if (res) {
                res.children?.push({ ...obj });
            }
        }
    }
    buildHierarchy(data: any, params:{topVenueParentLength?: number, includeOrgs?: boolean, orgId?: number, topOrgParentLength?: number}) {
        if (!data?.length) {
            return [];
        }
        const {topVenueParentLength,includeOrgs, orgId, topOrgParentLength} = {topVenueParentLength:0,includeOrgs:false, orgId:0, topOrgParentLength: 1, ...params}
        const infraData: Map<number, any[]> = new Map<number, any[]>();
        const orgData: any[] = [];
        const root: any[] = [];
        for (let i = 0; i < data.length; i++) {
            if (data[i]?.infraItemId) {
                const _infra = infraData.get(data[i].venueId) || [];
                _infra.push(data[i]);
                infraData.set(data[i].venueId, _infra);
            }
            else if (data[i]?.venueId) {
                data[i].children = infraData.get(data[i].venueId) || [];
                this.buildTree('venueId',data[i], root,topVenueParentLength);
            } else {
                data[i].children = [];
                orgData.push(data[i]);
            }
        }
        if(!root.length && !includeOrgs){
            return data;
        }
        if (includeOrgs && orgData.length) {
            if(!orgId){
                for (let i = 0; i < orgData.length; i++) {
                    orgData[i].children = root.filter((it: any) => it.orgId == orgData[i].orgId);
                    orgData[i].leafNode = orgData[i].children?.length == 0;
                }
                return orgData;
            }
            let res: any = [];
            for (let i = 0; i < orgData.length; i++) {
                orgData[i].children = root.filter((it: any) => it.orgId == orgData[i].orgId);
                orgData[i].leafNode = orgData[i].children?.length ? false : orgData[i].leafNode;
                this.buildTree('orgId',orgData[i], res,topOrgParentLength);
            }
            return root.filter((it: any) => it.orgId == orgId).concat(res);
            
        }
        return root;
    }

    denyParentVenue = (res: any, allowedVenues: Set<number>, orgId: number) => {
        const parentSet: Set<number> = new Set(res.reduce((acc: any, it: any) => {
            if (it.venueType && allowedVenues.has(it.venueId)) {
                acc = acc.concat(it?.parentPath)
                it.leafNode = true;
            }
            return acc;
        }, []))
        if (!parentSet.size) {
            return res;
        }
        return res.map((it: any) => {
            if (it.venueType && parentSet.has(it.venueId) && !allowedVenues.has(it.venueId)) {
                it.restricted = true;
            }
            return it;
        })
    }

    
}