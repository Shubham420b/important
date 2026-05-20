/* eslint-disable */
import {BindingScope, inject, injectable} from '@loopback/core';
import {Request, RestBindings} from '@loopback/rest';
import {BaseLogger} from '../logging';
import {TicketApiService} from './ticketapi.service';

export const CONVERSATIONS_STATUS = {
	ERROR: "Error",
	EMPTY: "Empty",
	DATA: "Data",
};

@injectable({scope: BindingScope.TRANSIENT})
export class AttachmentService extends BaseLogger {
	constructor(
		@inject('services.ticketapi')
		private ticketapi: TicketApiService,
		@inject(RestBindings.Http.REQUEST, {optional: true})
		protected req: Request) {
		super({method: req?.method || 'attachment', identifier: 'AttachmentService', url: req?.url || 'URL//', os: Util.currentOS(req?.headers), browser: Util.currentBrowser(req?.headers)})

	}

	retriveList = (data: any) => {
		try {
			if (data.error) {
				return {
					status: CONVERSATIONS_STATUS.ERROR
				}
			}
			if (data.data.length) {
				return {status: CONVERSATIONS_STATUS.DATA, list: data.data}
			}
			return {status: CONVERSATIONS_STATUS.EMPTY}

		} catch (e) {
			return {status: CONVERSATIONS_STATUS.ERROR}
		}
	}
	_getAttachment = async (ticketId: number, attachmentIds: any[], page: number = 1) => {
		return new Promise(async (resolve, reject) => {
			try {
				if (!ticketId || !attachmentIds || !attachmentIds.length) {
					resolve([])
					return
				}
				let cList = await this.ticketapi.getConversationsWithPagination(ticketId, page)
				let result = this.retriveList(cList)
				if (result.status == CONVERSATIONS_STATUS.ERROR) {
					resolve([])
					return
				} else if (result.status == CONVERSATIONS_STATUS.DATA) {

					let data = result.list.filter((it: any) => it.attachments).map((it: any) => it.attachments).reduce((acc: any, val: any) => {
						acc = acc.concat(val)
						return acc
					}, []).filter((it: any) => attachmentIds.includes(it.id)).map((it: any) => {return {id: it.id, attachment_url: it.attachment_url}})

					if (data.length) {
						resolve(data)
					} else {
						if (page > 10) {
							resolve([])
							return
						} else {
							resolve(await this._getAttachment(ticketId, attachmentIds, page + 1))
							return
						}
					}
				} else if (result.status == CONVERSATIONS_STATUS.EMPTY) {
					resolve([])
				}
			} catch (e) {
				resolve([])
			}
		})
	}
	getAttachment = async (ticketId: number, attachmentIds: any[]) => {
		return new Promise(async (resolve, reject) => {
			try {
				if (!ticketId || !attachmentIds || !attachmentIds.length) {
					resolve([])
					return
				}
				let page: number = 1
				let cList = await this._getAttachment(ticketId, attachmentIds, page)
				resolve(cList)
			} catch (e) {
				resolve([])
			}
		})
	}


}
