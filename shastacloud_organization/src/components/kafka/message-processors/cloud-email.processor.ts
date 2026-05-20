import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor, VenueAlarmItem } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { ReaderOrganizationRepository, UserRepository } from "../../../repositories";
import moment from "moment";
import { KafkaBindings } from "../keys";
import { KafkaProducerHandler } from "../services";
import PromisePool from "@supercharge/promise-pool";
import { EmailBindings, EmailHandler } from "../../email";
import { Auth0Bindings, Auth0Tenant } from "../../auth0";
import { CacheBindings, OrgCache } from "../../cache";
import { RoleCache } from "../../cache/services/role-cache.service";
import { Role } from "../../../models/role.model";
import { Organization } from "../../../models/organization.model";
import { Venue } from "../../../models/venue.model";
import { Identity } from "../../../models/user.model";
import { repository } from "@loopback/repository";


@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.EMAIL_TOPIC],
    config: { groupId: 'cloud-email' },
    fromBeginning: false,
})
export class CloudEmailProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(ReaderOrganizationRepository)
        private readerOrganizationRepository: ReaderOrganizationRepository,
        @inject(EmailBindings.HANDLER) private emailHandler: EmailHandler,
        @inject(KafkaBindings.PRODUCER_HANDLER)
        private producer: KafkaProducerHandler,
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
        @inject(CacheBindings.ROLE_CACHE)
        private roleCache: RoleCache,
        @inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[],
        @repository(UserRepository) public userRepository: UserRepository
    ) {
        super({ method: 'msgproc', identifier: options?.config?.groupId || 'Kafka' })
    }

    /**
     * Processes each Kafka message payload.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({ topic, message }: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            this.debug('messageValue: ',messageValue)
            if (messageValue) {
                let { id, category, raw_data, data } = extractKafkaPayload(topic, messageValue)
                this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                if (topic == KAFKA.TOPIC.EMAIL_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.UPGRADE_EMAIL:
                            this.sendUpgradeEmail(data, id);
                            break;
                        case KAFKA.CATEGORY.RELEASE_EMAIL:
                            this.sendReleaseEmail(data, id);
                            break;
                        case KAFKA.CATEGORY.QUOTE_EMAIL:
                            this.sendQuoteEmail(data, id);
                            break;
                        case KAFKA.CATEGORY.ALARM_MAIL:
                            this.sendAPAlarmEmail(data, id);
                            break;
                        case KAFKA.CATEGORY.RATE_LIMIT_EMAIL:
                            this.sendRateLimitEmail(data, id);
                            break;
                        case KAFKA.CATEGORY.FAILED_EMAIL:
                            this.sendFailedEmail(data, id);
                            break;
                        case KAFKA.CATEGORY.PASSPHRASE_EMAIL:
                            this.sendPassphraseEmail(data, id);
                            break;
                        case KAFKA.CATEGORY.PDF_REPORT:
                            this.sendPDFReportEmail(data, id);
                            break;
                        default:
                    }
                }

            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
    async sendQuoteEmail(data: any, identityId: string = 'unknown') {
        const { recipientsFlag, quoteId, orgId } = data;
        try {
            if (!data.identityId) {
                this.debug(`sendQuoteEmail [quoteId: ${quoteId}]: identityId not found`);
                return
            }
            const userData: Pick<Identity, 'email' | 'userName' | 'token' | 'topMspId'> = (await this.readerOrganizationRepository.execute(`select name as "userName", email, token, top_msp_id as "topMspId" from "Identity" where identity_id = $1 and is_active = true and blocked = false`,[data.identityId]))[0]
            if (!userData) {
                this.debug(`sendQuoteEmail [quoteId: ${quoteId}]: userData not found for identityId: ${data.identityId}`);
                return
            }
            const orgData: Pick<Organization, 'orgDisplayName' | 'billingRecipients'> | null = await this.readerOrganizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ['orgDisplayName', 'billingRecipients'] })
            if (!orgData) {
                this.debug(`sendQuoteEmail [quoteId: ${quoteId}]: orgData not found for orgId: ${orgId}`);
                return
            }
            let venueName = '';
            if (data.venueId) {
                const venueData: Pick<Venue, 'venueName'> | null = (await this.readerOrganizationRepository.execute(`select name as "venueName" from "Venue" where venue_id = $1 and is_active = true`,[data.venueId]))[0]
                if (venueData) {
                    venueName = ', ' + venueData.venueName;
                }else{
                    this.debug(`sendQuoteEmail [quoteId: ${quoteId}]: venueData not found for venueId: ${data.venueId}`);
                }
            }

            let emails = recipientsFlag ? [] : [userData.email];
            if (!recipientsFlag) {
                data.billingRecipients = orgData.billingRecipients || ''
                if (data.billingRecipients) {
                    data.billingRecipients = data.billingRecipients?.split(',') || []
                    data.billingRecipients = data.billingRecipients?.map((it: string) => { return it.trim() })
                }
            }


            if (data?.billingRecipients && Array.isArray(data?.billingRecipients)) {
                emails = Array.from(new Set(emails.concat(data?.billingRecipients)?.map((it: string) => it.toLowerCase())))
            }
            let emailSubject = "Shasta Proposal #" + data.quoteId + ' for ' + orgData.orgDisplayName + venueName;
            this.emailHandler.send({
                username: recipientsFlag ? '' : userData.userName,
                subject: emailSubject,
                email: emails,
                token: recipientsFlag ? '' : userData.token,
                orgId: orgId,
                quoteId: quoteId,
                fileName: 'Shasta-Proposal-' + moment().format('MMMM-D-YYYY') + '-' + quoteId + '.pdf',
                downloadUrl: process.env.BILLING_URL + '/doc/quotes/' + quoteId + '?identityId=' + data.identityId
            }, CONSTANT.EMAIL.QUOTE_MAIL, {topMspId: userData.topMspId})


        } catch (e) {
            this.error(`sendQuoteEmail [quoteId: ${quoteId}]: Error: ${e}`);
        }
    }
    async sendAPAlarmEmail(data: any, identityId: string = 'unknown') {
        try {
            let _data: VenueAlarmItem[] = data;
            let validVenueId: any = _data.map((_it: VenueAlarmItem) => _it.venueId);
            if (!validVenueId?.length)
                return;
            const res: any = await this.readerOrganizationRepository.execute(`
               select "Venue".venue_id, "Venue".venue_type, v.recipients from "Venue"
                join "Venue" v on ("Venue".site_id = v.venue_id and v.alarm_notifications = true)
            where "Venue".venue_id =any($1) and "Venue".is_active = true`,[validVenueId])
            validVenueId = res?.map((_it: any) => _it.venue_id);
            if (!validVenueId.length) {
                return;
            }
            validVenueId = new Set(validVenueId)

            
            PromisePool.withConcurrency(Math.min(10, _data.length))
                .for(_data)
                .process(async (item: VenueAlarmItem) => {
                    try {
                        if (!validVenueId.has(item.venueId))
                            return;
                        const venue = res.find((it: any) => it.venue_id == item.venueId)
                        if (!venue)
                            return;
                        let emailList: { user: string, email: string, token: string, top_msp_id: number }[] = [];
                        let orgData = await this.orgCache.get(item.orgId);
                        if(!orgData){
                            this.debug(`No org found ${item.orgId}`);
                            return;
                        }
                        if (venue.recipients) {
                            emailList = venue.recipients?.split(',').map((it: any) => {
                                return { user: '', email: it, token: '', top_msp_id: orgData?.topMspId };
                            });
                        } else {
                            const adminMSPRole = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.MSP.ID,{tag:'admin'});
                            const adminMSPIds = adminMSPRole.map((it: Role) => it.roleId);
                            const adminBusinessRole = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.BUSINESS.ID,{tag:'admin'});
                            const adminBusinessIds = adminBusinessRole.map((it: Role) => it.roleId);
                            const adminIds = [...adminMSPIds,...adminBusinessIds];
                            emailList = await this.readerOrganizationRepository.execute(`
                                with res as(
                                    select identity_id from "IdentityRolewithOrg" where org_id = ${orgData.mspId} and role_id in(${adminIds.join(',')})
                                    )
                                    select name as user,email,token,top_msp_id from "Identity" where identity_id in(select * from res) and is_active = true and blocked = false
                                `) as any
                        }

                        if (!emailList.length)
                            return;
                        const connectedInfras = item.infras?.filter((it: any) => it?.status == 'connected');
                        const disConnectedInfras = item.infras?.filter((it: any) => it?.status == 'disconnected');
                        const combinedItems: any = []
                        if (connectedInfras.length) {
                            combinedItems.push(
                                { subject: `${connectedInfras?.length} Infrastructure${connectedInfras?.length > 1 ? 's are' : ' is'} back online in venue: ${venue.name}`, venueName: venue.name, venueId: item.venueId, orgId: item.orgId, status: 'Online', venueType: venue.venue_type, infras: connectedInfras }
                            )
                        }
                        if (disConnectedInfras.length) {
                            combinedItems.push(
                                { subject: `Alert: (${disConnectedInfras?.length}) Infrastructure${disConnectedInfras?.length > 1 ? 's' : ''} went offline in venue: ${venue.name}`, venueName: venue.name, venueId: item.venueId, orgId: item.orgId, status: 'Offline', venueType: venue.venue_type, infras: disConnectedInfras }
                            )
                        }

                        emailList.forEach((it: any) => {
                            combinedItems.forEach((payload: any) => {
                                this.emailHandler.send({ ...it, ...payload }, CONSTANT.EMAIL.ALARM_MAIL, {topMspId: it.top_msp_id});
                            })
                        })
                        await Util.timeout(200);
                    } catch (e) {
                        this.error(`sendAPAlarmEmail: [venueId:${item.venueId}] Error: ${e}`);
                    }
                })

        } catch (e) {
            this.error(`sendAPAlarmEmail: Error: ${e}`);
        }
    }

    async sendUpgradeEmail(data: any, identityId: string = 'unknown') {
        const { orgId } = data;
        try {
            // const orgs = await this.
            this.info(`sendUpgradeEmail : [${identityId}] Data [${KAFKA.CATEGORY.UPGRADE_EMAIL}] : ${JSON.stringify(data)}`);
            try {

                const orgData: Pick<Organization, 'orgAddress' | 'mspId' | 'topMspId' | 'orgDisplayName'> | null = await this.readerOrganizationRepository.findOne({
                    where: { orgId: orgId, isActive: true }, fields: ['orgAddress','mspId','topMspId','orgDisplayName']
                });
                if (!orgData) {
                    this.debug(`sendUpgradeEmail : [${identityId}] Organization [${orgId}] not found`);
                    return
                }
                var timeFormat;
                if (data.scheduleDate) {
                    var time = Util.findTimeFromOrganizationAddress(
                        orgData?.orgAddress,
                        data.scheduleDate
                    );
                    timeFormat = moment.tz(
                        data.scheduleDate,
                        time.zone
                    ).format("YYYY-MM-DD HH:mm:ss",);

                    this.info(
                        `sendUpgradeEmail : [${identityId}] Organization [${orgId}] is scheduled at : ${timeFormat}`
                    );
                }

                const adminMSPRole = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.MSP.ID,{tag:'admin'});
                const adminMSPIds = adminMSPRole.map((it: Role) => it.roleId);

                const adminBusinessRole = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.BUSINESS.ID,{tag:'admin'});
                const adminBusinessIds = adminBusinessRole.map((it: Role) => it.roleId);
                const adminIds = [...adminMSPIds, ...adminBusinessIds];

                const userData = await this.readerOrganizationRepository.execute(`
                 select idn.identity_id as "identityId",
                    auth0_identity_id as "auth0UserId",
                    email,
                    name as "userName",
                    top_msp_id as "topMspId",
                    token, iro.role_id as "roleId"
                        from "Identity" idn
                    left join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro
                    on((iro.org_id = ${data.orgId} or iro.org_id = ${orgData.mspId} or iro.org_id = ${orgData.topMspId}) and idn.identity_id = iro.identity_id and idn.is_active = true)
                    where (iro.role_id in(${adminIds.join(',')}) or role_id in (select role_id from "Role" where 'firmware' = any(tags))) and blocked =  false
                 `)
                console.log("userData ", JSON.stringify(userData));

                for (var i = 0; i < userData.length; i++) {
                    if (data.reschedule == true) {
                        let venueCount = data.venues;
                        let infraCount = 0;
                        let venueIds = [];
                        let venueArray = [];
                        for (let i = 0; i < venueCount.length; i++) {
                            let venueData = {} as any;
                            let newDate = Util.findTimeFromOrganizationAddress(venueCount[i].venueAddress, venueCount[i].scheduleDate);
                            let scheduleDateTimeFormat = moment.tz(venueCount[i].scheduleDate, newDate.zone).format("YYYY-MM-DD HH:mm:ss",);
                            const changedFormat = moment.tz(venueCount[i].scheduleDate, newDate.zone).format("DD MMMM 'YY hh:mm A ",);
                            const timeZone = moment.tz(venueCount[i].scheduleDate, newDate.zone).format('z');
                            venueData["venueName"] = venueCount[i].venueName;
                            venueData["scheduleDate"] = changedFormat + timeZone;
                            venueData["venueAddress"] = venueCount[i].venueAddress;
                            venueData["infras"] = venueCount[i].infras;
                            venueArray.push(venueData);
                            venueIds.push(venueCount[i].venueId);
                            infraCount = infraCount + venueCount[i].infras;
                            //delete venueCount[i].venueAddress;
                        }

                        if (data.orgAdmin == false) {
                            this.producer.send(
                                KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                                userData[i].identityId,
                                [{value: JSON.stringify({
                                    id: userData[i].identityId,
                                    message: {
                                        category: KAFKA.CATEGORY.FIRMWARE_UPGRADE,
                                        data: {
                                            id: userData[i].identityId,
                                            message: {
                                                category: "FW_UPGRADE_EMAIL_RESCHEDULE",
                                                data: {
                                                    user: userData[i].userName,
                                                    email: userData[i].email,
                                                    scheduleId: data.scheduleId,
                                                    orgId: data.orgId,
                                                    orgName: data.orgName,
                                                    venues: venueCount.length,
                                                    infras: infraCount,
                                                    scheduleDate: timeFormat,
                                                    firmware: data.firmwareVersion,
                                                    scheduleName: data.scheduleName,
                                                    releaseNotes: data.releaseNotes
                                                },
                                            },
                                        },
                                    },
                                })}]
                            );
                        }
                        if (userData[i].roleId != 5) {
                            this.emailHandler.send(
                                {
                                    reschedule: true,
                                    user: userData[i].userName,
                                    email: userData[i].email,
                                    scheduleId: data.scheduleId,
                                    orgId: data.orgId,
                                    orgName: data.orgName,
                                    venues: venueArray,
                                    totalVenues: venueCount.length,
                                    totalInfras: infraCount,
                                    firmware: data.firmwareVersion,
                                    scheduleName: data.scheduleName,
                                    releaseNotes: data.releaseNotes,
                                    token: userData[i].token,
                                    venueIds: venueIds
                                },
                                CONSTANT.EMAIL.UPGRADE_EMAIL,
                                { topMspId: userData[i].topMspId }
                            );
                        }
                    } else if (data.complete == true) {
                        var completedtime = Util.findTimeFromOrganizationAddress(orgData?.orgAddress, data.completedAt)
                        var completedAtTimeFormat = moment.tz(
                            data.completedAt,
                            completedtime.zone
                        ).format("YYYY-MM-DD HH:mm:ss",);
                        const changedFormat = moment.tz(data.completedAt, completedtime.zone).format("DD MMMM 'YY hh:mm A ",);
                        const timeZone = moment.tz(data.completedAt, completedtime.zone).format('z');
                        const newFormat = changedFormat + timeZone;
                        var user = null;
                        if (data.triggeredBy != null) {
                            const userRes: Pick<Identity, 'userName'> = (await this.readerOrganizationRepository.execute(`select name as "userName" from "Identity" where identity_id = $1 and is_active = true`,[data.triggeredBy]))[0];
                            if(userRes){
                                user = userRes?.userName;
                            }
                        }

                        this.producer.send(
                            KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                            userData[i].identityId,
                            [{value: JSON.stringify({
                                id: userData[i].identityId,
                                message: {
                                    category: KAFKA.CATEGORY.FIRMWARE_UPGRADE,
                                    data: {
                                        id: userData[i].identityId,
                                        message: {
                                            category: "FW_UPGRADE_EMAIL_COMPLETE",
                                            data: {
                                                user: userData[i].userName,
                                                email: userData[i].email,
                                                orgId: data.orgId,
                                                scheduleId: data.scheduleId,
                                                orgName: orgData?.orgDisplayName,
                                                venues: data.venues,
                                                infras: data.infras,
                                                completedAt: completedAtTimeFormat,
                                                firmware: data.firmwareVersion,
                                                scheduleName: data.scheduleName,
                                                releaseNotes: data.releaseNotes
                                            },
                                        },
                                    },
                                },
                            })}]
                        );
                        if (userData[i].roleId != 5) {
                            this.emailHandler.send(
                                {
                                    complete: true,
                                    user: userData[i].userName,
                                    email: userData[i].email,
                                    orgId: data.orgId,
                                    scheduleId: data.scheduleId,
                                    orgName: orgData?.orgDisplayName,
                                    venues: data.venues,
                                    infraUpdated: data.infraUpdated,
                                    infraFailed: data.infraFailed,
                                    infraOffline: data.infraOffline,
                                    infraCanceled: data.infraCanceled,
                                    completedAt: newFormat,
                                    firmware: data.firmwareVersion,
                                    scheduleName: data.scheduleName,
                                    releaseNotes: data.releaseNotes,
                                    token: userData[i].token,
                                    userName: user
                                },
                                CONSTANT.EMAIL.UPGRADE_EMAIL,
                                { topMspId: userData[i].topMspId }
                            );
                        }
                    } else {
                        let venueCount = data.venues;
                        let venueArray = [];
                        let infraCount = 0;
                        for (let i = 0; i < venueCount?.length; i++) {
                            let venueData = {} as any;
                            let newDate = Util.findTimeFromOrganizationAddress(venueCount[i].venueAddress, venueCount[i].scheduleDate);
                            let scheduleDateTimeFormat = moment.tz(venueCount[i].scheduleDate, newDate.zone).format("YYYY-MM-DD HH:mm:ss",);
                            const changedFormat = moment.tz(venueCount[i].scheduleDate, newDate.zone).format("DD MMMM 'YY hh:mm A ",);
                            const timeZone = moment.tz(venueCount[i].scheduleDate, newDate.zone).format('z');
                            venueData["venueName"] = venueCount[i].venueName;
                            venueData["scheduleDate"] = changedFormat + timeZone;
                            venueData["venueAddress"] = venueCount[i].venueAddress;
                            venueData["infras"] = venueCount[i].infras;
                            venueArray.push(venueData);
                            infraCount = infraCount + venueCount[i].infras;
                            //delete venueCount[i].venueAddress;
                        }

                        this.producer.send(
                            KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                            userData[i].identityId,
                            [{value: JSON.stringify({
                                id: userData[i].identityId,
                                message: {
                                    category: KAFKA.CATEGORY.FIRMWARE_UPGRADE,
                                    data: {
                                        id: userData[i].identityId,
                                        message: {
                                            category: "FW_UPGRADE_EMAIL_CREATE",
                                            data: {
                                                user: userData[i].userName,
                                                email: userData[i].email,
                                                orgId: data.orgId,
                                                scheduleId: data.scheduleId,
                                                orgName: data.orgName,
                                                venues: venueCount.length,
                                                infras: infraCount,
                                                scheduleDate: timeFormat,
                                                firmware: data.firmwareVersion,
                                                scheduleName: data.scheduleName,
                                                releaseNotes: data.releaseNotes
                                            },
                                        },
                                    },
                                },
                            })}]
                        );
                        if (userData[i].roleId != 5) {
                            this.emailHandler.send(
                                {
                                    user: userData[i].userName,
                                    email: userData[i].email,
                                    scheduleId: data.scheduleId,
                                    orgId: data.orgId,
                                    orgName: data.orgName,
                                    venues: venueArray,
                                    totalVenues: venueCount.length,
                                    totalInfras: infraCount,
                                    firmware: data.firmwareVersion,
                                    releaseNotes: data.releaseNotes,
                                    token: userData[i].token
                                },
                                CONSTANT.EMAIL.UPGRADE_EMAIL,
                                { topMspId: userData[i].topMspId }
                            );
                        }
                    }
                }
            } catch (e) {
                console.log(`sendUpgradeEmail: Error: ${e}`);
            }
        } catch (e) {
            this.error(`sendUpgradeEmail: Error: ${e}`);
        }
    }

    async sendReleaseEmail(data: any, identityId: string = 'unknown') {
        try {
            // const orgs = await this.
            this.info(`sendReleaseEmail : [${identityId}] Data [${KAFKA.CATEGORY.RELEASE_EMAIL}] : ${JSON.stringify(data)}`);
            try {
                let orgQuery = ``;
                if (!data.associateAll && data.customOrgs?.length > 0) {
                    orgQuery = `and org.org_id in (${data.customOrgs.join(',')})`
                } else if (!data.associateAll && data.customOrgs?.length == 0) {
                    return;
                }

                const adminMSPRole = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.MSP.ID, { tag: 'admin' });
                const adminMSPIds = adminMSPRole.map((it: Role) => it.roleId);

                let getTopMspAdmins = await this.readerOrganizationRepository.execute(`select idn.name as "userName",
                idn.email, idn.token, idn.top_msp_id as "topMspId", org.org_id as "orgId", org.display_name as "orgName" from "Identity" idn
                join "IdentityRolewithOrg" idnrole on idn.identity_id = idnrole.identity_id
                join "Organization" org on idnrole.org_id = org.org_id
                where idn.is_active = true and idn.blocked = false and org.is_active = true
                and org.level = 2 and idnrole.role_id in (${adminMSPIds.join(',')}) ${orgQuery};`)

                this.info(`sendReleaseEmail: userData: ${JSON.stringify(getTopMspAdmins)}`);

                for (let i = 0; i < getTopMspAdmins?.length; i++) {
                    this.emailHandler.send(
                        {
                            userName: getTopMspAdmins[i].userName,
                            email: getTopMspAdmins[i].email,
                            orgId: getTopMspAdmins[i].orgId,
                            orgName: getTopMspAdmins[i].orgName,
                            releaseName: data.releaseName,
                            token: getTopMspAdmins[i].token
                        },
                        CONSTANT.EMAIL.RELEASE_EMAIL,
                        { topMspId: getTopMspAdmins[i].topMspId }
                    );
                }

            } catch (e) {
               console.log(`sendReleaseEmail: Error: ${e}`);
            }
        } catch (e) {
            this.error(`sendReleaseEmail: Error: ${e}`);
        }
    }

    async sendRateLimitEmail(data: any, identityId: string = 'unknown') {
        try {
            if (!data.payload || !Array.isArray(data?.payload)) {
                return
            }
            const payload = data.payload
            if (!payload?.length) {
                return;
            }

            if (payload?.length > 0) {
                for (let i = 0; i < payload?.length; i++) {
                    const orgData: Pick<Organization, 'orgAddress' | 'topMspId' | 'orgId'> | null = await this.readerOrganizationRepository.findOne({ where: { orgId: payload[i].org_id, isActive: true }, fields: ['orgAddress', 'topMspId', 'orgId'] });
                    if (!orgData) {
                        this.debug(`sendRateLimitEmail: orgData not found for orgId: ${payload[i].org_id}`);
                        continue;
                    }
                    var address: any = orgData?.orgAddress;
                    var newFormat: any;
                    if (address?.latitude && address?.longitude) {
                        var failedTime = Util.findTimeFromOrganizationAddress(address, payload[i].timestamp)
                        const formattedTime = moment.tz(payload[i].timestamp, failedTime.zone).format("MMMM DD, YYYY HH:mm ",);
                        const timeZone = moment.tz(payload[i].timestamp, failedTime.zone).format('z');
                        newFormat = formattedTime + timeZone;
                    } else {
                        const utcTime = moment.utc(payload[i].timestamp).format("MMMM DD, YYYY HH:mm ",);
                        newFormat = utcTime + 'UTC';
                    }
                    const adminMSPRole = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.MSP.ID,{tag:'admin'});
                    const adminMSPIds = adminMSPRole.map((it: Role) => it.roleId);
    
                    const query = `select email, name, token, top_msp_id from "Identity" identity
                    join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") idnroleorg
                    on (is_active = true and blocked =  false and idnroleorg.role_id in(${adminMSPIds.join(',')}) and idnroleorg.org_id = ${payload[i].org_id} and identity.identity_id = idnroleorg.identity_id)`
                    const identityRes: any = await this.readerOrganizationRepository.execute(query)

                    for (let j = 0; j < identityRes?.length; j++) {
                        this.emailHandler.send(
                            {
                                user: identityRes[j].name,
                                email: identityRes[j].email,
                                orgId: payload[i].org_id,
                                rateLimitCount: payload[i].rate_limit_count,
                                totalCount: payload[i].total_count,
                                webhookURL: payload[i].url,
                                timestamp: newFormat,
                                token: identityRes[j].token
                            },
                            CONSTANT.EMAIL.RATE_LIMIT_MAIL,
                            {topMspId: identityRes[j].top_msp_id}
                        );
                    }

                    var pstTime = moment.utc(payload[i].timestamp).tz("America/Los_Angeles").format("MMMM DD, YYYY HH:mm ");
                    var defaultFormat = pstTime + 'PST';

                    const tenant = this.tenants.find((it: Auth0Tenant) => it.rootOrg.orgId == orgData?.topMspId) || this.tenants.filter(tenant => tenant.isShasta)[0];
                    this.emailHandler.send(
                        {
                            user: 'Shasta',
                            email: tenant.supportEmail,
                            orgId: payload[i].org_id,
                            rateLimitCount: payload[i].rate_limit_count,
                            totalCount: payload[i].total_count,
                            webhookURL: payload[i].url,
                            timestamp: defaultFormat,
                            token: ''
                        },
                        CONSTANT.EMAIL.RATE_LIMIT_MAIL,
                        {topMspId: orgData?.topMspId}
                    );
                }
            }

        } catch (e) {
            this.error(`sendRateLimitEmail: Error: ${e}`);
        }
    }
    async sendFailedEmail(data: any, identityId: string = 'unknown') {
        try {
            if (!data.payload || !Array.isArray(data?.payload)) {
                return
            }
            const payload = data.payload
            if (!payload?.length) {
                return;
            }

            if (payload?.length > 0) {
                for (let i = 0; i < payload?.length; i++) {
                    const orgData: Pick<Organization, 'orgAddress' | 'orgId'> | null = await this.readerOrganizationRepository.findOne({ where: { orgId: payload[i].org_id, isActive: true }, fields: ['orgAddress', 'orgId'] });
                    if (!orgData) {
                        this.debug(`sendFailedEmail: orgData not found for orgId: ${payload[i].org_id}`);
                        continue;
                    }
                    var address: any = orgData?.orgAddress;
                    var newFormat: any;
                    if (address?.latitude && address?.longitude) {
                        var failedTime = Util.findTimeFromOrganizationAddress(address, payload[i].timestamp)
                        const formattedTime = moment.tz(payload[i].timestamp, failedTime.zone).format("MMMM DD, YYYY HH:mm ",);
                        const timeZone = moment.tz(payload[i].timestamp, failedTime.zone).format('z');
                        newFormat = formattedTime + timeZone;
                    } else {
                        const utcTime = moment.utc(payload[i].timestamp).format("MMMM DD, YYYY HH:mm ",);
                        newFormat = utcTime + 'UTC';
                    }
                    
                    const adminMSPRole = await this.roleCache.getRolesByOrg(CONSTANT.LEVEL_TYPE.MSP.ID,{tag:'admin'});
                    const adminMSPIds = adminMSPRole.map((it: Role) => it.roleId);

                    const identityRes = await this.readerOrganizationRepository.execute(`select email,name, token, top_msp_id from "Identity" identity
                    join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") idnroleorg
                    on (is_active = true and blocked =  false and idnroleorg.role_id in(${adminMSPIds.join(',')}) and idnroleorg.org_id = ${payload[i].org_id} and identity.identity_id = idnroleorg.identity_id)`)

                    for (let j = 0; j < identityRes?.length; j++) {
                        this.emailHandler.send(
                            {
                                user: identityRes[j].name,
                                email: identityRes[j].email,
                                orgId: payload[i].org_id,
                                failedCount: payload[i].failed_count,
                                totalCount: payload[i].total_count,
                                timestamp: newFormat,
                                webhookURL: payload[i].url,
                                statusCode: payload[i].status_code,
                                errorRes: payload[i].error,
                                token: identityRes[j].token
                            },

                            CONSTANT.EMAIL.FAILED_MAIL,
                            {topMspId: identityRes[j].top_msp_id}
                        );
                    }
                }
            }

        } catch (e) {
            this.error(`sendFailedEmail: Error: ${e}`);
        }
    }

    async sendPassphraseEmail(data: any, identityId: string) {
        try {
            this.info(`sendPassphraseEmail : [${identityId}] Data [${KAFKA.CATEGORY.PASSPHRASE_EMAIL}] : ${JSON.stringify(data)}`);

            let orgData = await this.orgCache.get(data.orgId);
            if(!orgData) {
                this.debug(`No org found ${data.orgId}`);
                return;
            }
            let topMspId = orgData?.topMspId;

            this.emailHandler.send(
                {
                    email: data.email,
                    ssid: data.ssid,
                    passphrase: data.passphrase,
                    qrcode: data.qrcode,
                    orgId: data.orgId,
                    name: data.name,
                },
                CONSTANT.EMAIL.PASSPHRASE_EMAIL,
                { topMspId: topMspId }
            );
        }
        catch(e) {
            this.error(`Error in sending passphrase email: `,e);
        }
    }

    async sendPDFReportEmail(data: any, identityId: string) { 
        try {
            this.info(`sendPDFReportEmail : [${identityId}] Data [${KAFKA.CATEGORY.PDF_REPORT}] : ${JSON.stringify(data)}`);

            if (!data.identityId) {
                this.debug(`sendPDFReportEmail: identityId not found`);
                return; 
            }

            const userData: Pick<Identity, 'userName' | 'token'> = (await this.readerOrganizationRepository.execute(`select name as "userName", token from "Identity" where identity_id = $1 and is_active = true and blocked = false`,[data.identityId]))[0]
            if (!userData) {
                this.debug(`sendPDFReportEmail: userData not found for identityId: ${data.identityId}`);
                return
            }
            const orgInfo = await this.orgCache.get(data.orgId);

            this.emailHandler.send(
                {
                    email: data.email,
                    fileName: data.fileName,
                    downloadUrl: data.downloadUrl,
                    name: userData.userName,
                    token: userData.token,
                    presignedUrl: true
                },
                CONSTANT.EMAIL.PDF_REPORT,
                {topMspId: orgInfo?.topMspId!}
            )

        } catch(e) {
            this.error(`sendPDFReportEmail expand-analytics: Error: ${e}`);
        }
    }
}
