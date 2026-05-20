/***
 * 
 * Email template
 * @file alarm-email.ts
 * @description Email template for firmware upgrade schedule
 * @author Sneha A
 * @since 24 Feb 2022
 */
export function getShastaScheduleCompleteTemplate(data: any){
    const identityName: string = Util.titleCaseString(data.user || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const infraUpdated: number = data.infraUpdated || 0
    const infraFailed: number = data.infraFailed || 0
    const infraOffline: number = data.infraOffline || 0
    const infraCanceled: number = data.infraCanceled || 0
    const venues: number = data.venues || 0
    const completedAt: string = data.completedAt || ''
    const orgId: number = data.orgId || 0
    const scheduleId: number = data.scheduleId || 0
    var releaseNotes: string = data.releaseNotes || ''
    releaseNotes = releaseNotes.replace(/(<([^>]+)>)/ig, '')

    const reportURL: string = `${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}`
    var adminNote = '';
    if(data.userName != null) {
        const adminName = Util.titleCaseString(data.userName);
        adminNote = `Note: Admin ${adminName} triggered Update Now`
    }
    var failedInfras = '';
    if(infraFailed != 0 && infraFailed > 0) {
        failedInfras = `Click here to view failed infrastructure on ${data.commonText} Cloud\r\n${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}scheduleStatus:Failed\r\n\r\n`
    }

    return `Software Updated\r\n\r\n${identityName},\r\n\r\nYour organization ${orgName} has been updated\r\n\r\nResults:\r\n\r\nTotal Venues: ${venues}\r\n\r\nTotal Infrastructure Updated: ${infraUpdated}\r\n\r\nTotal Infrastructure Failed: ${infraFailed}\r\n\r\n${failedInfras}Total Infrastructure Delayed: ${infraOffline}${infraCanceled > 0 ? `\r\n\r\nTotal Infrastructure Canceled: ${infraCanceled}` : ''}\r\n\r\nCompletion Date: ${completedAt}\r\n\r\nClick here to see update results on ${data.commonText} Cloud\r\n${reportURL}\r\n\r\nRelease Notes:\r\n${releaseNotes}\r\n\r\n`
}

export function getMspScheduleCompleteTemplate(data: any){
    const identityName: string = Util.titleCaseString(data.user || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const infraUpdated: number = data.infraUpdated || 0
    const infraFailed: number = data.infraFailed || 0
    const infraOffline: number = data.infraOffline || 0
    const infraCanceled: number = data.infraCanceled || 0
    const venues: number = data.venues || 0
    const completedAt: string = data.completedAt || ''
    const orgId: number = data.orgId || 0
    const scheduleId: number = data.scheduleId || 0
    var releaseNotes: string = data.releaseNotes || ''
    releaseNotes = releaseNotes.replace(/(<([^>]+)>)/ig, '')

    const reportURL: string = `${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}`
    var adminNote = '';
    if(data.userName != null) {
        const adminName = Util.titleCaseString(data.userName);
        adminNote = `Note: Admin ${adminName} triggered Update Now`
    }
    var failedInfras = '';
    if(infraFailed != 0 && infraFailed > 0) {
        failedInfras = `Click here to view failed infrastructure on ${data.commonText} Cloud\r\n${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}scheduleStatus:Failed\r\n\r\n`
    }

    return `Software Updated\r\n\r\n${identityName},\r\n\r\nYour organization ${orgName} has been updated\r\n\r\nResults:\r\n\r\nTotal Venues: ${venues}\r\n\r\nTotal Infrastructure Updated: ${infraUpdated}\r\n\r\nTotal Infrastructure Failed: ${infraFailed}\r\n\r\n${failedInfras}Total Infrastructure Delayed: ${infraOffline}${infraCanceled > 0 ? `\r\n\r\nTotal Infrastructure Canceled: ${infraCanceled}` : ''}\r\n\r\nCompletion Date: ${completedAt}\r\n\r\nClick here to see update results on ${data.commonText} Cloud\r\n${reportURL}\r\n\r\nRelease Notes:\r\n${releaseNotes}\r\n\r\n`
}
