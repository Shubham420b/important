/***
 * 
 * Email template
 * @file alarm-email.ts
 * @description Email template for firmware upgrade reschedule
 * @author Sneha A
 * @since 24 Feb 2022
 */
export function getShastaRescheduleTextTemplate(data: any){
    const identityName: string = Util.titleCaseString(data.user || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const firmware: string = data.firmware || ''
    const totalInfras: number = data.totalInfras || 0
    const totalVenues: number = data.totalVenues || 0
    const orgId: number = data.orgId || 0
    const scheduleId: number = data.scheduleId || 0
    var releaseNotes: string = data.releaseNotes || ''
    releaseNotes = releaseNotes.replace(/(<([^>]+)>)/ig, '')

    const scheduleURL: string = `${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}venues:${data.venueIds.join(',')}`
    const venueURL: string = `${data.webHost}/organization/${orgId}/venues?search=scheduleId:${scheduleId}venues:${data.venueIds.join(',')}`
    var note = `${totalInfras} infrastructure within ${totalVenues} Venues will be affected.\r\n\r\nClick here to view infrastructure on ${data.commonText} Cloud\r\n${scheduleURL}\r\n\r\nClick here to view venues on ${data.commonText} Cloud\r\n${venueURL}`
    if(data.totalVenues == 1 && data.totalInfras == 0) {
        note = `No infrastructure are associated to the venue(s). Any infrastructure added before the update window would be included in this update schedule.`
    }
    
    const tableRows:string[] = new Array(data.venues.length + 1);
    tableRows[0] = `Venue Name,\t\tTotal infrastructure to be updated,\tDate of Schedule\r\n`
    
    data.venues.forEach((item: {venueName: string, scheduleDate:Date, infras: number}, index: number) => {
        tableRows[index+1] = (`${item.venueName},\t${item.infras},\t${item.scheduleDate}\r\n`);
    });

    return `Software Update Scheduled\r\n\r\n${identityName},\r\n\r\nFirmware release ${firmware} is now available! Release notes listed below.\r\n\r\nPlanned Update Reschedule:\r\n\r\nOrganization: ${orgName}\r\n\r\nImpact: ${note}\r\n\r\nWhen: Update is rescheduled for each venue as follows:\r\n\r\n${tableRows.join('')}\r\n\r\nImpact:\r\nAs the update is applied to your infrastructure, a reboot is performed resulting in an operational impact of 5 minutes.\r\n\r\nRelease Notes:\r\n${releaseNotes}\r\n\r\n`
}

export function getMspRescheduleTextTemplate(data: any){
    const identityName: string = Util.titleCaseString(data.user || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const firmware: string = data.firmware || ''
    const totalInfras: number = data.totalInfras || 0
    const totalVenues: number = data.totalVenues || 0
    const orgId: number = data.orgId || 0
    const scheduleId: number = data.scheduleId || 0
    var releaseNotes: string = data.releaseNotes || ''
    releaseNotes = releaseNotes.replace(/(<([^>]+)>)/ig, '')

    const scheduleURL: string = `${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}venues:${data.venueIds.join(',')}`
    const venueURL: string = `${data.webHost}/organization/${orgId}/venues?search=scheduleId:${scheduleId}venues:${data.venueIds.join(',')}`
    var note = `${totalInfras} infrastructure within ${totalVenues} Venues will be affected.\r\n\r\nClick here to view infrastructure on ${data.commonText} Cloud\r\n${scheduleURL}\r\n\r\nClick here to view venues on ${data.commonText} Cloud\r\n${venueURL}`
    if(data.totalVenues == 1 && data.totalInfras == 0) {
        note = `No infrastructure are associated to the venue(s). Any infrastructure added before the update window would be included in this update schedule.`
    }
    
    const tableRows:string[] = new Array(data.venues.length + 1);
    tableRows[0] = `Venue Name,\t\tTotal infrastructure to be updated,\tDate of Schedule\r\n`
    
    data.venues.forEach((item: {venueName: string, scheduleDate:Date, infras: number}, index: number) => {
        tableRows[index+1] = (`${item.venueName},\t${item.infras},\t${item.scheduleDate}\r\n`);
    });

    return `Software Update Scheduled\r\n\r\n${identityName},\r\n\r\nFirmware release ${firmware} is now available! Release notes listed below.\r\n\r\nPlanned Update Reschedule:\r\n\r\nOrganization: ${orgName}\r\n\r\nImpact: ${note}\r\n\r\nWhen: Update is rescheduled for each venue as follows:\r\n\r\n${tableRows.join('')}\r\n\r\nImpact:\r\nAs the update is applied to your infrastructure, a reboot is performed resulting in an operational impact of 5 minutes.\r\n\r\nRelease Notes:\r\n${releaseNotes}\r\n\r\n`
}