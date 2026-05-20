import { dividerTemplate } from './divider';
import { footerTemplate } from './footer';
import { headerImageTemplate } from './header-image';
import { styleTemplate } from './style';
import { Util } from '../../../../global/util';

export function generateShastaPassphraseEmail(data: any) {
  

  const name: string = Util.titleCaseString(data.name || '' );
  const qrcode = 'cid:qrcode';
  const ssid = data.ssid || '';
  const passphrase = data.passphrase || '';

  const unSubscribeURL: string = '#" style="pointer-events: none; cursor: default;';
  const stylewithHeader = styleTemplate()
  const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'New Network Passphrase' })
  const divider = dividerTemplate()
  const footer = footerTemplate({ unSubscribeURL, showEnvironment: process.env.NODE_ENV !== 'prod', environment: process.env.NODE_ENV || '' })


  return`<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
<html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml" xmlns:o="urn:schemas-microsoft-com:office:office">

${stylewithHeader}
<body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
  <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%" style="background-color: #ffffff; width: 100%;">

    <tr>
      <td align="center" class="r3-c">
        <table cellspacing="0" cellpadding="0" border="1" role="presentation" width="600" class="r4-o" style="table-layout: fixed; width: 600px;">
          <tr>
            <td valign="top" class="r11-i" style="background-color: #ffffff;">
              <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">

                ${headerImage}

                <tr>
                  <td class="r12-c" align="center">
                    <table cellspacing="0" cellpadding="0" border="0" role="presentation" width="100%" class="r9-o" style="table-layout: fixed; width: 100%;">
                      <tr>
                        <td class="r17-i" style="background-color: #ffffff; padding-bottom: 10px; padding-left: 20px; padding-right: 20px; padding-top: 25px; text-align: left;">
                          <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                            <tr>
                              <th width="100%" valign="top" class="r6-c" style="font-weight: normal;">
                                <table cellspacing="0" cellpadding="0" border="0" role="presentation" width="100%" class="r1-o" style="table-layout: fixed; width: 100%;">
                                  <tr>
                                    <td valign="top" class="r7-i">
                                      <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">

                                        <!-- Greeting -->
                                        <tr>
                                          <td class="r10-i nl2go-default-textstyle" align="center" style="color: #3b3f44; font-family: arial, helvetica, sans-serif; font-size: 16px; line-height: 1.5; padding-bottom: 1px; padding-top: 0px;">
                                            <p style="margin:0; color:#000000; font-family: arial, helvetica, sans-serif; text-align: left;"><b>${name},</b></p>
                                            <p style="text-align: left; margin:0;">You have been granted secure network access. Please find your connection details below:</p>
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="18" style="font-size: 18px; line-height: 18px;"></td>
                                        </tr>

                                        <!-- QR label -->
                                        <tr>
                                          <td class="r10-i nl2go-default-textstyle" align="left" style="color: #111111; font-family: arial, helvetica, sans-serif; font-size: 16px; line-height: 1.5;">
                                            <b>Scan the QR Code</b>
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="12" style="font-size: 12px; line-height: 12px;"></td>
                                        </tr>

                                        <!-- QR image -->
                                        <tr>
                                          <td align="center">
                                            <img src="${qrcode}" width="160" height="160" alt="QR Code" border="0" />
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="26" style="font-size: 26px; line-height: 26px;"></td>
                                        </tr>

                                        <!-- Details heading -->
                                        <tr>
                                          <td class="r10-i nl2go-default-textstyle" align="left" style="color: #333333; font-family: arial, helvetica, sans-serif; font-size: 16px; line-height: 1.5;">
                                            <b>Network Details:</b> Below are your network credentials
                                          </td>
                                        </tr>

                                        <!-- Thin divider -->
                                        <tr>
                                          <td style="padding-top: 12px;">
                                            <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                              <tr><td height="1" style="background-color:#e1e1e1;"></td></tr>
                                            </table>
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="16" style="font-size: 16px; line-height: 16px;"></td>
                                        </tr>

                                        <!-- Credentials box -->
                                        <tr>
                                          <td>
                                            <table width="100%" cellspacing="0" cellpadding="12" border="0" role="presentation" style="background-color:#ffffff;">
                                              <tr>
                                                <td width="60%" align="left" valign="middle" style="color:#999999; font-family: arial, helvetica, sans-serif; font-size:16px; line-height:1.5;">SSID</td>
                                                <td width="40%" align="left" valign="middle" style="color:#999999; font-family: arial, helvetica, sans-serif; font-size:16px; line-height:1.5;">PASSPHRASE</td>
                                              </tr>
                                              <tr>
                                                <td colspan="2">
                                                  <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                                    <tr><td height="1" style="background-color:#e9e9e9;"></td></tr>
                                                  </table>
                                                </td>
                                              </tr>
                                              <tr>
                                                <td align="left" valign="middle" style="color:#333333; font-family: arial, helvetica, sans-serif; font-size:16px; line-height:1.5;">${ssid}</td>
                                                <td align="left" valign="middle" style="color:#333333; font-family: arial, helvetica, sans-serif; font-size:16px; line-height:1.5;">${passphrase}</td>
                                              </tr>
                                              <tr>
                                                <td colspan="2">
                                                  <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                                    <tr><td height="1" style="background-color:#e9e9e9;"></td></tr>
                                                  </table>
                                                </td>
                                              </tr>
                                            </table>
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="120" style="font-size: 120px; line-height: 120px;"></td>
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
</html>`.trim();
}

export function generateMspPassphraseEmail(data: any) {
  const name: string = Util.titleCaseString(data.name || '' );
  const qrcode = 'cid:qrcode';
  const ssid = data.ssid || '';
  const passphrase = data.passphrase || '';

  const unSubscribeURL: string = '#" style="pointer-events: none; cursor: default;';
  const stylewithHeader = styleTemplate()
  const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'New Network Passphrase' })
  const divider = dividerTemplate()
  const footer = footerTemplate({ unSubscribeURL, showEnvironment: process.env.NODE_ENV !== 'prod', environment: process.env.NODE_ENV || '' })

  return`
  <!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
<html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml" xmlns:o="urn:schemas-microsoft-com:office:office">

${stylewithHeader}
<body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
  <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%" style="background-color: #ffffff; width: 100%;">

    <tr>
      <td align="center" class="r3-c">
        <table cellspacing="0" cellpadding="0" border="1" role="presentation" width="600" class="r4-o" style="table-layout: fixed; width: 600px;">
          <tr>
            <td valign="top" class="r11-i" style="background-color: #ffffff;">
              <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">

                ${headerImage}

                <tr>
                  <td class="r12-c" align="center">
                    <table cellspacing="0" cellpadding="0" border="0" role="presentation" width="100%" class="r9-o" style="table-layout: fixed; width: 100%;">
                      <tr>
                        <td class="r17-i" style="background-color: #ffffff; padding-bottom: 10px; padding-left: 20px; padding-right: 20px; padding-top: 25px; text-align: left;">
                          <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                            <tr>
                              <th width="100%" valign="top" class="r6-c" style="font-weight: normal;">
                                <table cellspacing="0" cellpadding="0" border="0" role="presentation" width="100%" class="r1-o" style="table-layout: fixed; width: 100%;">
                                  <tr>
                                    <td valign="top" class="r7-i">
                                      <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">

                                        <!-- Greeting -->
                                        <tr>
                                          <td class="r10-i nl2go-default-textstyle" align="center" style="color: #3b3f44; font-family: arial, helvetica, sans-serif; font-size: 16px; line-height: 1.5; padding-bottom: 1px; padding-top: 0px;">
                                            <p style="margin:0; color:#000000; font-family: arial, helvetica, sans-serif; text-align: left;"><b>${name},</b></p>
                                            <p style="text-align: left; margin:0;">You have been granted secure network access. Please find your connection details below:</p>
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="18" style="font-size: 18px; line-height: 18px;"></td>
                                        </tr>

                                        <!-- QR label -->
                                        <tr>
                                          <td class="r10-i nl2go-default-textstyle" align="left" style="color: #111111; font-family: arial, helvetica, sans-serif; font-size: 16px; line-height: 1.5;">
                                            <b>Scan the QR Code</b>
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="12" style="font-size: 12px; line-height: 12px;"></td>
                                        </tr>

                                        <!-- QR image -->
                                        <tr>
                                          <td align="center">
                                            <img src="${qrcode}" width="160" height="160" alt="QR Code" border="0" />
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="26" style="font-size: 26px; line-height: 26px;"></td>
                                        </tr>

                                        <!-- Details heading -->
                                        <tr>
                                          <td class="r10-i nl2go-default-textstyle" align="left" style="color: #333333; font-family: arial, helvetica, sans-serif; font-size: 16px; line-height: 1.5;">
                                            <b>Network Details:</b> Below are your network credentials
                                          </td>
                                        </tr>

                                        <!-- Thin divider -->
                                        <tr>
                                          <td style="padding-top: 12px;">
                                            <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                              <tr><td height="1" style="background-color:#e1e1e1;"></td></tr>
                                            </table>
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="16" style="font-size: 16px; line-height: 16px;"></td>
                                        </tr>

                                        <!-- Credentials box -->
                                        <tr>
                                          <td>
                                            <table width="100%" cellspacing="0" cellpadding="12" border="0" role="presentation" style="background-color:#ffffff;">
                                              <tr>
                                                <td width="60%" align="left" valign="middle" style="color:#999999; font-family: arial, helvetica, sans-serif; font-size:16px; line-height:1.5;">SSID</td>
                                                <td width="40%" align="left" valign="middle" style="color:#999999; font-family: arial, helvetica, sans-serif; font-size:16px; line-height:1.5;">PASSPHRASE</td>
                                              </tr>
                                              <tr>
                                                <td colspan="2">
                                                  <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                                    <tr><td height="1" style="background-color:#e9e9e9;"></td></tr>
                                                  </table>
                                                </td>
                                              </tr>
                                              <tr>
                                                <td align="left" valign="middle" style="color:#333333; font-family: arial, helvetica, sans-serif; font-size:16px; line-height:1.5;">${ssid}</td>
                                                <td align="left" valign="middle" style="color:#333333; font-family: arial, helvetica, sans-serif; font-size:16px; line-height:1.5;">${passphrase}</td>
                                              </tr>
                                              <tr>
                                                <td colspan="2">
                                                  <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                                    <tr><td height="1" style="background-color:#e9e9e9;"></td></tr>
                                                  </table>
                                                </td>
                                              </tr>
                                            </table>
                                          </td>
                                        </tr>

                                        <tr class="nl2go-responsive-hide">
                                          <td height="120" style="font-size: 120px; line-height: 120px;"></td>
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
</html>`.trim();
}