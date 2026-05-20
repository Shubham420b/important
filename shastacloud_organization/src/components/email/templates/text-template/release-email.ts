export function getShastaReleaseTextTemplate(data:any){
     const identityName: string = Util.titleCaseString(data.userName || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const releaseName: string = Util.titleCaseString(data.releaseName || '')
    const orgId: string = data.orgId || 0
    const releaseURL : string = `${data.webHost}/organization/${orgId}/updates/releases/${releaseName}/overview`
    const schedulerURL : string = `${data.webHost}/organization/${orgId}/updates/scheduling/add`
    
    return `${identityName},\r\n\r\nA new firmware release ${releaseName} is now available under your MSP account. You 
    can view the release details by clicking on this link ${releaseURL}.\r\n\r\nOrganization: ${orgName}\r\n\r\n
    You can now schedule the rollout using the firmware scheduler here ${schedulerURL}`
}

export function getMspReleaseTextTemplate(data:any){
    const identityName: string = Util.titleCaseString(data.userName || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const releaseName: string = Util.titleCaseString(data.releaseName || '')
    const orgId: string = data.orgId || 0
    const releaseURL : string = `${data.webHost}/organization/${orgId}/updates/releases/${releaseName}/overview`
    const schedulerURL : string = `${data.webHost}/organization/${orgId}/updates/scheduling/add`
    
    return `${identityName},\r\n\r\nA new firmware release ${releaseName} is now available under your MSP account. You 
    can view the release details by clicking on this link ${releaseURL}.\r\n\r\nOrganization: ${orgName}\r\n\r\n
    You can now schedule the rollout using the firmware scheduler here ${schedulerURL}`
}