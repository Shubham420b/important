import { humanReadableTimeDiff } from "../../utils";

/***
 * 
 * Email template
 * @file alarm-email.ts
 * @description Email template for ap alarm
 * @author Sneha A
 * @since 24 Feb 2022
 */
export function getShastaAlarmTextTemplate(data: any){
    const identityName: string = data?.user ? Util.titleCaseString(data?.user || '')+',' : ''
    const orgId: number = data.orgId || 0
    const venueId: number = data.venueId || 0
    const venueName: string = data.venueName || ''
    
    const infraArr = new Uint32Array(data.infras.length);
    const tableRows = new Array<string>(infraArr.length+1);
    const suffix: string = infraArr?.length > 1 ? 's':''
    const {status, description, timeColumn} = data.status == 'Online' ? 
        {
        description: `The following infrastructure${data?.infras?.length > 1 ? 's are':' is'} back online.`,
        status: data.status,
        timeColumn: 'Connected'
    } :{
        description: `${data.commonText} Cloud has lost connection to the following infrastructure${suffix}. This could indicate a device issue or loss of connectivity between the device and the Cloud.`,
        status: data.status,
        timeColumn: 'Last Seen'
    }
    tableRows[0] = `Status,\t\t${timeColumn},\tAP Name,\tMac Address,\tVenue\r\n`
    
    data.infras.forEach((item: {infraItemId: number,macAddress:string,infraCategory: number, type: string, infraType: string,lastStatusAt: Date, displayName: string, status: string,infraTypeId: number}, index: number) => {
        tableRows[index+1] = (`${status},\t\t${humanReadableTimeDiff(item.lastStatusAt)},\t${item.displayName} (${item.type} - ${item.infraType}),\t${item.macAddress},\t${venueName}\r\n`);
        infraArr[index] = item.infraItemId;
    });
    const infraURL: string = `${data.webHost}/organization/${orgId}/infra?quickFilter=All&search=venues:${venueId}infras:${infraArr.join(',')}`

    return `${identityName}\r\n${description}\r\n\r\n${tableRows.join('')}\r\nClick to view the Infrastructure${suffix} on ${data.commonText} Cloud\r\n${infraURL}\r\n\r\n`
}

export function getMspAlarmTextTemplate(data: any){
    const identityName: string = data?.user ? Util.titleCaseString(data?.user || '')+',' : ''
    const orgId: number = data.orgId || 0
    const venueId: number = data.venueId || 0
    const venueName: string = data.venueName || ''
    
    const infraArr = new Uint32Array(data.infras.length);
    const tableRows = new Array<string>(infraArr.length+1);
    const suffix: string = infraArr?.length > 1 ? 's':''
    const {status, description, timeColumn} = data.status == 'Online' ? 
        {
        description: `The following infrastructure${data?.infras?.length > 1 ? 's are':' is'} back online.`,
        status: data.status,
        timeColumn: 'Connected'
    } :{
        description: `${data.commonText} Cloud has lost connection to the following infrastructure${suffix}. This could indicate a device issue or loss of connectivity between the device and the Cloud.`,
        status: data.status,
        timeColumn: 'Last Seen'
    }
    tableRows[0] = `Status,\t\t${timeColumn},\tAP Name,\tMac Address,\tVenue\r\n`
    
    data.infras.forEach((item: {infraItemId: number,macAddress:string,infraCategory: number, type: string, infraType: string,lastStatusAt: Date, displayName: string, status: string,infraTypeId: number}, index: number) => {
        tableRows[index+1] = (`${status},\t\t${humanReadableTimeDiff(item.lastStatusAt)},\t${item.displayName} (${item.type} - ${item.infraType}),\t${item.macAddress},\t${venueName}\r\n`);
        infraArr[index] = item.infraItemId;
    });
    const infraURL: string = `${data.webHost}/organization/${orgId}/infra?quickFilter=All&search=venues:${venueId}infras:${infraArr.join(',')}`

    return `${identityName}\r\n${description}\r\n\r\n${tableRows.join('')}\r\nClick to view the Infrastructure${suffix} on ${data.commonText} Cloud\r\n${infraURL}\r\n\r\n`
}
