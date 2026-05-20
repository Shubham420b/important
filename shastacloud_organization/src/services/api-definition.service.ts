
export interface APIDef {
 code: number,
 tag: string,
 name: string,
 method: string,
 url: string,
 regex: any | RegExp,
 description: string
}

export const apiDefList:APIDef[] = [
    
    {
        code: 101,
        tag:"Identity",
        name: "CREATE_IDENTITY",
        method: "POST",
        url: "/identity",
        regex: /^\/identity[^\/]*$/,
        description: "Create new Identity"
    },
    {
        code: 102,
        tag:"Identity",
        name: "UPDATE_IDENTITY",
        method: "PUT",
        url: "/identity/{id}",
        regex: /^\/identity\/([a-z0-9-]+)[^\/]*$/,
        description: "Update Identity"
    },
    {
        code: 103,
        tag:"Identity",
        name: "DELETE_IDENTITY",
        method: "DELETE",
        url: "/identity/{id}",
        regex: /^\/identity\/([a-z0-9-]+)[^\/]*$/,
        description: "Delete Identity"
    },
    {
        code: 104,
        tag:"Identity",
        name: "CONTROL_IDENTITY",
        method: "PUT",
        url: "/identity/{id}/block",
        regex: /^\/identity\/([a-z0-9-]+)\/block[^\/]*$/,
        description: "Control Identity to access Resource"   
    },
    {
        code: 106,
        tag:"Organization",
        name: "CREATE_ORGANIZATION",
        method: "POST",
        url: "organization",
        regex: /^\/organization[^\/]*$/,
        description: "Create Organization"
    },
    {
        code: 107,
        tag:"Organization",
        name: "UPDATE_ORGANIZATION",
        method: "PUT",
        url: "organization/{id}",
        regex: /^\/organization\/([0-9]+)[^\/]*$/,
        description: "Update Organization" 
    },
    {
        code: 108,
        tag:"Organization",
        name: "DELETE_ORGANIZATION",
        method: "DELETE",
        url: "organization/{id}",
        regex: /^\/organization\/([0-9]+)[^\/]*$/,
        description: "Delete Organization"
    },
    // {
    //     code: 109,
    //     tag:"Organization",
    //     name: "CONTROL_OLS",
    //     method: "POST",
    //     url: "organization/{id}/ols",
    //     regex: /^\/organization\/([0-9]+)\/ols[^\/]*$/,
    //     description: "Control Organization to access OLS feature"
    // },
    // {
    //     code: 110,
    //     tag:"Organization",
    //     name: "CONTROL_MARKETPLACE",
    //     method: "POST",
    //     url: "organization/{id}/marketplace",
    //     regex: /^\/organization\/([0-9]+)\/marketplace[^\/]*$/,
    //     description: "Control Organization to access Marketplace"
    // },


    ///

]

export function buildActionPayload(url: string,method: string){
    try{
        let payload:any = {}
        method = method.toUpperCase()
        const result = apiDefList.filter((it:APIDef) => method == it.method && it.regex.test(url))
        if(!result.length){
            return undefined
        }
        payload['action'] = result[0]
        payload['logId'] = `${payload?.action?.code}-${new Date().getTime()}`
        payload['tag'] = payload?.action?.tag || undefined
        return payload

    }catch(e){
        console.log(e)
        return undefined
    }
}

// let a = [
//   "CRETAE_ORGANIZATION",
//   "UPDATE_ORGANIZATION",
//   "DELETE_ORGANIZATION",
  
//   "CREATE_IDENTITY",
//   "UPDATE_IDENTITY",
//   "DELETE_IDENTITY",
//   "CONTROL_IDENTITY",
//   ""
// ]

// let action = [
//     "ORGANIZATION",
//     "IDENTITY",
//     "INVITE",
//     "CONFIGURATION",
//     "FIRMWARE",
//     "INFRASTRUCTURE",
//     "VENUE"
// ]


export const tagsList = [
    'Identity',
    'Organization',
    'Configuration',
    'Infrastructure'
]

export function filterTags(list:any){
    
    if(!list.length){
        return []
    }
    list.map((it:string) => it.toLowerCase())
    return Array.from(new Set(tagsList.filter((it:string) => list.includes(it.toLowerCase()))))
}