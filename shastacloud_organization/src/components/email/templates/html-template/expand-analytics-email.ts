import { dividerTemplate } from './divider';
import { footerTemplate } from './footer';
import { headerImageTemplate } from './header-image';
import { styleTemplate } from './style';
import { Util } from '../../../../global/util';

export function generateShastaExportAnalyticsEmail(data: any) {

    const name: string = Util.titleCaseString(data.name || '' );
    const email: string = data.email || '';
    
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`;
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Deployment Summary Report' })
    const divider = dividerTemplate()
    const footer = footerTemplate({ unSubscribeURL, showEnvironment: process.env.NODE_ENV !== 'prod', environment: process.env.NODE_ENV || '' })

    return`
    <!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
    <html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml"
        xmlns:o="urn:schemas-microsoft-com:office:office">
    
    ${stylewithHeader}
    <body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
        <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%"
            style="background-color: #ffffff; width: 100%;">
    
            <tr>
                <td align="center" class="r3-c">
                    <!-- Match identity template: use border="1" and fixed 600px width -->
                    <table cellspacing="0" cellpadding="0" border="1" role="presentation" width="600" class="r4-o"
                        style="table-layout: fixed; width: 600px;">
                        <tr>
                            <td valign="top" class="r11-i" style="background-color: #ffffff;">
                                <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                    ${headerImage}
                                    <tr>
                                        <td class="r12-c" align="center">
                                            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                                                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                                                <tr>
                                                    <td class="r17-i"
                                                        style="background-color: #ffffff; padding-bottom: 10px; padding-left: 20px; padding-right: 20px; padding-top: 25px; text-align: left;">
                                                        <table width="100%" cellspacing="0" cellpadding="0" border="0"
                                                            role="presentation">
                                                            <tr>
                                                                <th width="100%" valign="top" class="r6-c"
                                                                    style="font-weight: normal;">
                                                                    <table cellspacing="0" cellpadding="0" border="0"
                                                                        role="presentation" width="100%" class="r1-o"
                                                                        style="table-layout: fixed; width: 100%;"><!-- -->
                                                                        <tr>
                                                                            <td valign="top" class="r7-i">
                                                                                <table width="100%" cellspacing="0"
                                                                                    cellpadding="0" border="0"
                                                                                    role="presentation">
                                                                                    
                                                                                    <!-- Body copy -->
                                                                                    <tr>
                                                                                        <td
                                                                                          class="r10-i nl2go-default-textstyle"
                                                                                          align="left"
                                                                                          style="
                                                                                            color: #111111;
                                                                                            font-family: arial, helvetica, sans-serif;
                                                                                            font-size: 16px;
                                                                                            line-height: 1.6;
                                                                                          "
                                                                                        >
                                                                                          <p style="margin:0;">
                                                                                            A copy of the Deployment summary report is attached with the email.
                                                                                          </p>
                                                                                        </td>
                                                                                    </tr>
                                                                                    <tr
                                                                                      class="nl2go-responsive-hide"
                                                                                    >
                                                                                      <td
                                                                                        height="20"
                                                                                        style="font-size: 24px; line-height: 24px;"
                                                                                      ></td>
                                                                                    </tr>
                                                                                    <!-- Contact -->
                                                                                    <tr>
                                                                                        <td
                                                                                          class="r10-i nl2go-default-textstyle"
                                                                                          align="left"
                                                                                          style="
                                                                                            color: #111111;
                                                                                            font-family: arial, helvetica, sans-serif;
                                                                                            font-size: 16px;
                                                                                            line-height: 1.6;
                                                                                          "
                                                                                        >
                                                                                          <p style="margin:0;">
                                                                                            If you have any questions please contact us at
                                                                                            <a href="mailto:support@shasta.cloud" style="color: #4D65A4; text-decoration: none;">support@shasta.cloud</a>
                                                                                          </p>
                                                                                        </td>
                                                                                    </tr>
                                                                                    <tr
                                                                                      class="nl2go-responsive-hide"
                                                                                    >
                                                                                      <td
                                                                                        height="120"
                                                                                        style="font-size: 120px; line-height: 120px;"
                                                                                      ></td>
                                                                                    </tr>
                                                                                </table>
                                                                            </td>
                                                                        </tr>
                                                                    </table>
                                                                </th>
                                                            </tr>
                                                        </table>
                                                    </td>
                                                </tr>
                                            </table>
                                        </td>
                                    </tr>
                                    ${divider}
                                    ${footer}
                                </table>
                            </td>
                        </tr>
                    </table>
                </td>
            </tr>
        </table>
    </body>
    
    </html>
    `.trim();
}

export function generateMspExportAnalyticsEmail(data: any) {

    const name: string = Util.titleCaseString(data.name || '' );
    const email: string = data.email || '';
    
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`;
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Deployment Summary Report' })
    const divider = dividerTemplate()
    const footer = footerTemplate({ unSubscribeURL, showEnvironment: process.env.NODE_ENV !== 'prod', environment: process.env.NODE_ENV || '' })

    return`
    <!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
    <html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml"
        xmlns:o="urn:schemas-microsoft-com:office:office">
    
    ${stylewithHeader}
    <body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
        <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%"
            style="background-color: #ffffff; width: 100%;">
    
            <tr>
                <td align="center" class="r3-c">
                    <!-- Match identity template: use border="1" and fixed 600px width -->
                    <table cellspacing="0" cellpadding="0" border="1" role="presentation" width="600" class="r4-o"
                        style="table-layout: fixed; width: 600px;">
                        <tr>
                            <td valign="top" class="r11-i" style="background-color: #ffffff;">
                                <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                    ${headerImage}
                                    <tr>
                                        <td class="r12-c" align="center">
                                            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                                                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                                                <tr>
                                                    <td class="r17-i"
                                                        style="background-color: #ffffff; padding-bottom: 10px; padding-left: 20px; padding-right: 20px; padding-top: 25px; text-align: left;">
                                                        <table width="100%" cellspacing="0" cellpadding="0" border="0"
                                                            role="presentation">
                                                            <tr>
                                                                <th width="100%" valign="top" class="r6-c"
                                                                    style="font-weight: normal;">
                                                                    <table cellspacing="0" cellpadding="0" border="0"
                                                                        role="presentation" width="100%" class="r1-o"
                                                                        style="table-layout: fixed; width: 100%;"><!-- -->
                                                                        <tr>
                                                                            <td valign="top" class="r7-i">
                                                                                <table width="100%" cellspacing="0"
                                                                                    cellpadding="0" border="0"
                                                                                    role="presentation">
                                                                                    
                                                                                    <!-- Body copy -->
                                                                                    <tr>
                                                                                        <td
                                                                                          class="r10-i nl2go-default-textstyle"
                                                                                          align="left"
                                                                                          style="
                                                                                            color: #111111;
                                                                                            font-family: arial, helvetica, sans-serif;
                                                                                            font-size: 16px;
                                                                                            line-height: 1.6;
                                                                                          "
                                                                                        >
                                                                                          <p style="margin:0;">
                                                                                            A copy of the Deployment summary report is attached with the email.
                                                                                          </p>
                                                                                        </td>
                                                                                    </tr>
                                                                                    <tr
                                                                                      class="nl2go-responsive-hide"
                                                                                    >
                                                                                      <td
                                                                                        height="20"
                                                                                        style="font-size: 24px; line-height: 24px;"
                                                                                      ></td>
                                                                                    </tr>
                                                                                    <!-- Contact -->
                                                                                    <tr>
                                                                                        <td
                                                                                          class="r10-i nl2go-default-textstyle"
                                                                                          align="left"
                                                                                          style="
                                                                                            color: #111111;
                                                                                            font-family: arial, helvetica, sans-serif;
                                                                                            font-size: 16px;
                                                                                            line-height: 1.6;
                                                                                          "
                                                                                        >
                                                                                          <p style="margin:0;">
                                                                                            If you have any questions please contact us at
                                                                                            <a href="mailto:support@shasta.cloud" style="color: #4D65A4; text-decoration: none;">support@shasta.cloud</a>
                                                                                          </p>
                                                                                        </td>
                                                                                    </tr>
                                                                                    <tr
                                                                                      class="nl2go-responsive-hide"
                                                                                    >
                                                                                      <td
                                                                                        height="120"
                                                                                        style="font-size: 120px; line-height: 120px;"
                                                                                      ></td>
                                                                                    </tr>
                                                                                </table>
                                                                            </td>
                                                                        </tr>
                                                                    </table>
                                                                </th>
                                                            </tr>
                                                        </table>
                                                    </td>
                                                </tr>
                                            </table>
                                        </td>
                                    </tr>
                                    ${divider}
                                    ${footer}
                                </table>
                            </td>
                        </tr>
                    </table>
                </td>
            </tr>
        </table>
    </body>
    
    </html>
    `.trim();
}