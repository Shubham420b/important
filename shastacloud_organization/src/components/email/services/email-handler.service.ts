import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { SendEmailCommand, SendRawEmailCommand, SESClient } from "@aws-sdk/client-ses";
import fs from 'fs';
import axios from "axios";
import { BaseLogger } from "../../../logging";
import { AWSBindings } from "../../aws";
import { emailTemplates } from "../templates";
import { EmailBindings } from "../keys";
import { EmailConfig } from "../types";
import { ReaderDbDataSource } from "../../../datasources";
import { Auth0Bindings, Auth0Tenant } from "../../auth0";

var mimemessage = require('mimemessage');
type EmailTemplates = keyof typeof emailTemplates;


@injectable({ tags: { [ContextTags.KEY]: EmailBindings.HANDLER }, scope: BindingScope.SINGLETON })
export class EmailHandler extends BaseLogger {
    constructor(
        @inject(AWSBindings.SES_CLIENT) private sesClient: SESClient,
        @inject(EmailBindings.CONFIG) private config: EmailConfig,
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[]
    ) {
        super({ identifier: 'email-handler' });
    }


    send = async (data: any, topic: string, options?: { topMspId: number }) => {
        try {
            const tenant = this.tenants.find((it: Auth0Tenant) => it.rootOrg.orgId == options?.topMspId) || this.tenants.filter(tenant => tenant.isShasta)[0];
            data.email = await this.validateEmails(data?.email);
            const opt: any = this.buildEmailTemplate(data, topic, tenant);
            if (!opt) {
                throw ("Not implemented " + topic);
            }

            let params: any;
            let res;
            if (!opt?.raw) {
                res = await this.sesClient.send(new SendEmailCommand(this.buildEmailContent(opt, tenant)));
            } else {
                params = await this.buildRawEmailContent(opt, tenant);
                res = await this.sesClient.send(new SendRawEmailCommand(params));
            }
            this.debug(`[${JSON.stringify(data?.email || '')}]: Email sent successfully.`);
        } catch (e) {
            this.error(`Error in send email [${JSON.stringify(data?.email || '')}]: ${Util.stringifyError(e)}`);
        }
    }

    private buildEmailTemplate(data: any, topic: string, tenant: any) {
        let templateType = tenant.rootOrg.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID ? 'Shasta' : 'Msp';
        data['imageString'] = tenant.commonImageUrlString;
        data['webHost'] = tenant.webHost;
        data['commonText'] = tenant.commonText;
        switch (topic) {
            case CONSTANT.EMAIL.ALARM_MAIL:
                return {
                    subject: data.subject,
                    html: true,
                    data: emailTemplates[`generate${templateType}AlarmTemplate` as EmailTemplates]?.(data),
                    text: emailTemplates[`get${templateType}AlarmTextTemplate` as EmailTemplates]?.(data),
                    to: data.email
                }

            case CONSTANT.EMAIL.INVITE_USER:
                return {
                    subject: "Identity Invitation",
                    html: true,
                    data: emailTemplates[`generate${templateType}UserEmailTemplate` as EmailTemplates]?.(data),
                    text: emailTemplates[`generate${templateType}UserTextTemplate` as EmailTemplates]?.(data),
                    to: data.email
                }

            case CONSTANT.EMAIL.NEW_INVITE_USER:
                return {
                    subject: "Identity Invitation",
                    html: true,
                    data: emailTemplates[`generate${templateType}NewUserEmailTemplate` as EmailTemplates]?.(data),
                    text: emailTemplates[`get${templateType}NewUserTextTemplate` as EmailTemplates]?.(data),
                    to: data.email
                }

            case CONSTANT.EMAIL.BROADCAST:
                return {
                    subject: data.subject,
                    html: true,
                    data: emailTemplates[`generate${templateType}BroadcastEmailTemplate` as EmailTemplates]?.(data),
                    text: emailTemplates[`get${templateType}BroadcastTextTemplate` as EmailTemplates]?.(data),
                    to: data.email
                }

            case CONSTANT.EMAIL.NOTIFICATION_EMAIL:
                return {
                    subject: data.subject,
                    html: true,
                    data: emailTemplates[`generate${templateType}NotificationEmailTemplate` as EmailTemplates]?.(data),
                    text: emailTemplates[`get${templateType}NotificationTextTemplate` as EmailTemplates]?.(data),
                    to: data.email
                }

            case CONSTANT.EMAIL.RELEASE_EMAIL:
                return {
                    subject: "New Firmware Release Available",
                    html: true,
                    data: emailTemplates[`generate${templateType}ReleaseEmailTemplate` as EmailTemplates]?.(data),
                    text: emailTemplates[`get${templateType}ReleaseTextTemplate` as EmailTemplates]?.(data),
                    to: data.email
                }

            case CONSTANT.EMAIL.UPGRADE_EMAIL:
                if (data.reschedule == true) {
                    return {
                        subject: "Software Update Scheduled",
                        html: true,
                        data: emailTemplates[`generate${templateType}UpgradeRescheduleTemplate` as EmailTemplates]?.(data),
                        text: emailTemplates[`get${templateType}RescheduleTextTemplate` as EmailTemplates]?.(data),
                        to: data.email
                    }

                } else if (data.complete == true) {
                    return {
                        subject: "Software Updated",
                        html: true,
                        data: emailTemplates[`generate${templateType}UpgradeCompleteTemplate` as EmailTemplates]?.(data),
                        text: emailTemplates[`get${templateType}ScheduleCompleteTemplate` as EmailTemplates]?.(data),
                        to: data.email
                    }
                }
                else {
                    return {
                        subject: "Software Update Scheduled",
                        html: true,
                        data: emailTemplates[`generate${templateType}UpgradeTemplate` as EmailTemplates]?.(data),
                        text: emailTemplates[`get${templateType}ScheduleTextTemplate` as EmailTemplates]?.(data),
                        to: data.email
                    }
                }

            case CONSTANT.EMAIL.QUOTE_MAIL:
                data['salesEmail'] = tenant.salesEmail;
                return {
                    subject: data.subject || `${data.commonText} Cloud - Proposal`,
                    html: true,
                    data: emailTemplates[`generate${templateType}QuoteEmailTemplate` as EmailTemplates]?.(data),
                    text: emailTemplates[`get${templateType}QuoteTextTemplate` as EmailTemplates]?.(data),
                    to: data.email,
                    raw: true,
                    useBcc: true,
                    file: true,
                    ...data
                }

            case CONSTANT.EMAIL.FAILED_MAIL:
                return {
                    subject: "Webhook Failures",
                    html: true,
                    data: emailTemplates[`generate${templateType}WebhookFailedTemplate` as EmailTemplates]?.(data),
                    // text: getWebhookFailedTemplate(data),
                    to: data.email
                }

            case CONSTANT.EMAIL.RATE_LIMIT_MAIL:
                data['supportEmail'] = tenant.supportEmail;
                return {
                    subject: "Webhook Rate Limit Exceeded",
                    html: true,
                    data: emailTemplates[`generate${templateType}WebhookRateLimitTemplate` as EmailTemplates]?.(data),
                    // text: getWebhookRateLimitTemplate(data),
                    to: data.email
                }

            case CONSTANT.EMAIL.PASSPHRASE_EMAIL:
                return {
                    subject: "Wi-Fi Passphrase Information",
                    html: true,
                    data: emailTemplates[`generate${templateType}PassphraseEmail` as EmailTemplates]?.(data),
                    //text: emailTemplates[`get${templateType}PassphraseTextTemplate` as EmailTemplates]?.(data),
                    to: data.email,
                    raw: true,
                    useBcc: false,
                    qrcode: data.qrcode
                }


            case CONSTANT.EMAIL.PDF_REPORT:
                return {
                    subject: "Deployment summary report",
                    html: true,
                    data: emailTemplates[`generate${templateType}ExportAnalyticsEmail` as EmailTemplates]?.(data),
                    to: data.email,
                    raw: true,
                    useBcc: false,
                    file: true,
                    fileName: data.fileName,
                    downloadUrl: data.downloadUrl,
                    presignedUrl: data.presignedUrl
                }
            default:
                this.error('Not implemented ' + topic)
                return;
        }
    }
    private buildEmailContent(options: any, tenant: any) {
        let params: any = {
            Destination: {
                ToAddresses: Array.isArray(options.to) ? options.to : [options.to]
            },
            ReplyToAddresses: [`${tenant.commonText} Cloud Support <${tenant.supportEmail}>`],
            ConfigurationSetName: this.config.sesConfigSet,
            Message: {
                Body: {},
                Subject: {
                    Charset: "UTF-8",
                    Data: options.subject
                }
            },
            Source: `${tenant.commonText} Cloud <` + tenant.sourceEmail + `>`
        };
        if (options.html) {
            params.Message.Body["Html"] = {
                Charset: "UTF-8",
                Data: options.data
            };
        }
        if (options.text) {
            params.Message.Body["Text"] = {
                Charset: "UTF-8",
                Data: options.text
            };
        }

        return params;
    }
    private buildRawEmailContent = async (options: any, tenant: any) => {
        return new Promise(async (resolve, reject) => {
            try {
                var mailContent = mimemessage.factory({ contentType: 'multipart/mixed', body: [] });
                mailContent.header('From', `${tenant.commonText} Cloud <` + tenant.sourceEmail + `>`);
                mailContent.header('To', Array.isArray(options.to) ? options.to : [options.to]);
                mailContent.header('Subject', options.subject);
                if (options?.useBcc && ['prod', 'staging'].includes(process.env.NODE_ENV!)) {
                    mailContent.header('Bcc', tenant.quoteBccEmail);
                }

                var alternateEntity = mimemessage.factory({
                    contentType: 'multipart/alternative',
                    body: []
                });
                if (options.html) {
                    var htmlEntity = mimemessage.factory({
                        contentType: 'text/html;charset=utf-8',
                        body: options.data
                    });
                    alternateEntity.body.push(htmlEntity);
                }

                if (options.text) {
                    const textEntity = mimemessage.factory({
                        contentType: 'text/plain;charset=utf-8',
                        body: options.text
                    });
                    alternateEntity.body.push(textEntity);
                }
                mailContent.body.push(alternateEntity);

                // Handle QR code inline image
                if (options?.qrcode) {
                    // Extract base64 data from data URI
                    const base64Match = options.qrcode.match(/^data:image\/png;base64,(.+)$/);
                    if (base64Match && base64Match[1]) {
                        const base64Data = base64Match[1];
                        
                        var qrImageEntity = mimemessage.factory({
                            contentType: 'image/png',
                            contentTransferEncoding: 'base64',
                            body: base64Data
                        });
                        qrImageEntity.header('Content-Disposition', 'inline');
                        qrImageEntity.header('Content-ID', '<qrcode>');
                        mailContent.body.push(qrImageEntity);
                    }
                }

                if (options?.file) {
                    let filePath: any = await downloadFile(Util._objectWithProperties(options, ['fileName', 'downloadUrl', 'presignedUrl']));
                    if (!filePath)
                        return reject('Cannot download file');
                    var data: any = fs.readFileSync(filePath, 'base64')
                    fs.unlink(filePath, () => { })

                    let pdfEntity = mimemessage.factory({
                        contentType: 'application/pdf',
                        contentTransferEncoding: 'base64',
                        body: data
                    });
                    pdfEntity.header('Content-Disposition', 'attachment ;filename="' + options.fileName + '"');
                    mailContent.body.push(pdfEntity);
                }

                resolve({
                    ConfigurationSetName: this.config.sesConfigSet,
                    ReplyToAddresses: [`${tenant.commonText} Cloud Support <${tenant.supportEmail}>`],
                    RawMessage: {
                        Data: Buffer.from(mailContent.toString())
                    },
                });
            } catch (err) {
                reject(err);
            }
        })
    }
    private validateEmails = async (to: string | string[]) => {
        return new Promise(async (resolve, reject) => {
            try {
                if (!to) {
                    return reject("No Email specified.");
                }
                if (Array.isArray(to)) {
                    to = Array.from(new Set(to.filter(it => it).map(it => it.toLowerCase())));
                    if (!to.length) {
                        return reject("No Emails specified.");
                    }
                    const query = `                   
                    select array_agg(LOWER(email)) from "Unsubscribe" where 
                    email ilike any(array[${to.map(it => `'${it}'`).join(', ')}])
                    `
                    const userInUnsubscribe = await this.readerDataSource.execute(query);
                    const unsubcribeList = userInUnsubscribe[0]?.array_agg || [];
                    if (!unsubcribeList.length) {
                        return resolve(to);
                    }
                    const validEmails = to.reduce((acc: string[], item: string) => {
                        if (!unsubcribeList.includes(item)) {
                            acc.push(item);
                        }
                        return acc;
                    }, [])
                    if (!validEmails.length) {
                        return reject("Emails found in unsubcribe bucket.");
                    }
                    return resolve(validEmails)
                } else {
                    const userInUnsubscribe = await this.readerDataSource.execute(`select unsubscribed_id from "Unsubscribe" where email ilike '${to}'`);
                    if (userInUnsubscribe.length) {
                        return reject("Email found in unsubcribe bucket.");
                    }
                    resolve(to);
                }
            } catch (err) {
                reject(err);
            }

        })
    }
}

const path = require('path')



const downloadFile = async (data: any) => {
    return new Promise(async (resolve, reject) => {
        var fileName = ''
        try {
            fileName = data.fileName;
            const safeFileNameRegex = /^[a-zA-Z0-9_\-]+\.pdf$/i;

            if(!fileName || typeof fileName !== 'string' || !safeFileNameRegex.test(fileName)) {
                throw new Error('Invalid file name');
            }

            const headers: any = {};
            if(data.presignedUrl !== true) {
                headers['Authorization'] = 'Bearer ' + process.env.TOKEN_SECRET_KEY;
            }

            const response = await axios({
                url: data.downloadUrl,
                method: 'GET',
                responseType: 'stream',
                //headers: { 'Authorization': 'Bearer ' + process.env.TOKEN_SECRET_KEY }
                headers: headers
            });

            const pathURl = path.join(__dirname, fileName);

            response.data.pipe(fs.createWriteStream(pathURl))
                .on('error', (err: any) => {
                    console.log(`downloadFile: fileName: ${fileName}, While saving Error: ${Util.stringifyError(err)}`)

                    resolve('')
                })
                .once('close', () => resolve(pathURl));

        } catch (e) {

            console.log(`downloadFile: fileName: ${fileName}, Error: ${Util.stringifyError(e)}`)
            resolve('')
        }
    })

}



