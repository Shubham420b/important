
export function getShastaBroadcastTextTemplate(data: any){
    const identityName:string = Util.titleCaseString(data.userName || '')
    const timeline:{date:string, startTime: string, endTime: string,timeZone: string} = data.timeline || {}
    
    return ''
}

export function getMspBroadcastTextTemplate(data: any){
    const identityName:string = Util.titleCaseString(data.userName || '')
    const timeline:{date:string, startTime: string, endTime: string,timeZone: string} = data.timeline || {}
    
    return ''
}