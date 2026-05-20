/***
 * 
 * Email template
 * @file identity-invitation.ts
 * @description Email template for invitation for new identity
 * @author Ajay Kumawat
 * @since 24 Feb 2022
 */


export function getShastaNewUserTextTemplate(data:any){
    const identityName:string = Util.titleCaseString(data.username || '')
    const orgName:string = Util.titleCaseString(data.org_name || '')
    const role:string = Util.titleCaseString(data.user_role || '')
    const email:string = data.email || ''
    const password:string = data.password || ''
    const loginURL:string = data.webHost || ''
    
    return `${identityName},\r\nYou have been invited to join the ${orgName} organization and you are assigned the role of ${role}.\r\n\r\nUsername: ${email}\r\nPassword: ${password}\r\n\r\nClick below link to Register\r\n${loginURL}\r\n\r\n`
}

export function getMspNewUserTextTemplate(data:any){
    const identityName:string = Util.titleCaseString(data.username || '')
    const orgName:string = Util.titleCaseString(data.org_name || '')
    const role:string = Util.titleCaseString(data.user_role || '')
    const email:string = data.email || ''
    const password:string = data.password || ''
    const loginURL:string = data.webHost || ''
    
    return `${identityName},\r\nYou have been invited to join the ${orgName} organization and you are assigned the role of ${role}.\r\n\r\nUsername: ${email}\r\nPassword: ${password}\r\n\r\nClick below link to Register\r\n${loginURL}\r\n\r\n`
}