/***
 * 
 * Email template
 * @file forgot-password.ts
 * @description Email template for reset password
 * @author Ajay Kumawat
 * @since 10 May 2023
 */


export function getShastaQuoteTextTemplate(data:any){
    const identityName:string = Util.titleCaseString(data.username || '')
    const quoteUrl:string = data.webHost + '/organization/' + data.orgId + '/marketplace/proposals/' + data.quoteId
    
    return `${identityName},\r\nA copy of your proposal is attached, and you can also view the proposal online.\r\n\r\nYou can view or modify the proposal online at ${quoteUrl}\r\n\r\nIf you have any questions please contact us at mailto:${data.salesEmail}\r\n\r\n`
}

export function getMspQuoteTextTemplate(data:any){
    const identityName:string = Util.titleCaseString(data.username || '')
    const quoteUrl:string = data.webHost + '/organization/' + data.orgId + '/marketplace/proposals/' + data.quoteId
    
    return `${identityName},\r\nA copy of your proposal is attached, and you can also view the proposal online.\r\n\r\nYou can view or modify the proposal online at ${quoteUrl}\r\n\r\nIf you have any questions please contact us at mailto:${data.salesEmail}\r\n\r\n`
}