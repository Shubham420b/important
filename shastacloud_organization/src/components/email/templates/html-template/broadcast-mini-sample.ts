export function getShastaBroadcastSample(commonText?: string, supportEmail?: string) {
    return `

                    <p style="text-align: left;">
                    We will be updating the Shasta Staging cloud to Release 2.5.1 on <span style="font-weight: bold;">Monday, December 30,</span> between <span style="font-weight: bold;">12 am</span> and <span style="font-weight: bold;">3 am</span> <span style="font-weight: bold;">UTC</span>.
                    </p>
                    <br/>
                    <h3 style="text-align: left;">Release highlights </h3>
                                                                                                       
                    <ul style="text-align: left;" align="left">
                        <li>Switching
                        <li>Switching
                            <ul style="text-align: left;" align="left">
                                <li>
                                Per port statistics and port friendly name
                                </li>
                                <li>
                                Ability to override Switch profile VLAN settings directly on switch port
                                </li>
                                <li>
                                Switch profile - added LLDP-MED configuration (requires new SW firmware)
                                </li>
                            </ul>
                    </li>
                    <li>Wi-Fi - advance settings (PMF, ATF, re-key interval, client timeout)
                        
                    </li>
                    <li>New Hardware:  support for EAP-111 WiFi6 2x2, MediaTek based (requires new AP firmware)
                        
                    </li>
                    <li> NMS Integration: MQTT streaming of switch port and Access Point port statistics
                    </li>
                    <li>Mobile App (iOS) - create a simple passphrase network directly from the mobile app
                    </li>
                    <li>Web UI - bulk move infrastructure between organizations</li>
                    <li>Platform - Introduced PATCH API support </li>
                    </ul>  

                            <br/>
                            
                            

                            <p style="text-align: left;">
                            Please reach out to <a  style="
                            cursor: pointer;
                            display: inline;
                            color: #b2b2b2;
                            text-decoration: underline;
                            " href="mailto:${supportEmail}">${supportEmail}</a> if you have any questions.
                            </p>
                            <br/>
                            <p style="text-align: left;">
                                Thanks,
                            </p>
                            <p style="text-align: left;">
                                Team Shasta
                            </p>
                            

    `;
}
export function getMspBroadcastSample(commonText?: string, supportEmail?: string) {
    return `
    
                    <p style="text-align: left;">
                    We will be updating the ${commonText} Staging cloud to Release 2.5.1 on <span style="font-weight: bold;">Monday, December 30,</span> between <span style="font-weight: bold;">12 am</span> and <span style="font-weight: bold;">3 am</span> <span style="font-weight: bold;">UTC</span>.
                    </p>
                    <br/>
                    <h3 style="text-align: left;">Release highlights </h3>
                                                                                                       
                    <ul style="text-align: left;" align="left">
                        <li>Switching
                        <li>Switching
                            <ul style="text-align: left;" align="left">
                                <li>
                                Per port statistics and port friendly name
                                </li>
                                <li>
                                Ability to override Switch profile VLAN settings directly on switch port
                                </li>
                                <li>
                                Switch profile - added LLDP-MED configuration (requires new SW firmware)
                                </li>
                            </ul>
                    </li>
                    <li>Wi-Fi - advance settings (PMF, ATF, re-key interval, client timeout)
                        
                    </li>
                    <li>New Hardware:  support for EAP-111 WiFi6 2x2, MediaTek based (requires new AP firmware)
                        
                    </li>
                    <li> NMS Integration: MQTT streaming of switch port and Access Point port statistics
                    </li>
                    <li>Mobile App (iOS) - create a simple passphrase network directly from the mobile app
                    </li>
                    <li>Web UI - bulk move infrastructure between organizations</li>
                    <li>Platform - Introduced PATCH API support </li>
                    </ul>  

                            <br/>
                            
                            

                            <p style="text-align: left;">
                            Please reach out to <a  style="
                            cursor: pointer;
                            display: inline;
                            color: #b2b2b2;
                            text-decoration: underline;
                            " href="mailto:${supportEmail}">${supportEmail}</a> if you have any questions.
                            </p>
                            <br/>
                            <p style="text-align: left;">
                                Thanks,
                            </p>
                            <p style="text-align: left;">
                                Team ${commonText}
                            </p>
                            

`;
}
export function getBroadcastImgSample(img: string = '') {
    return img ? imageHeaderHtml.replace('$1', img) : '';
}
//https://ogranization-logo.s3.ap-south-1.amazonaws.com/email-templates/R2.5.1-Staging.png

const imageHeaderHtml = `
<tr>
    <td class="r12-c" align="center">
        <table cellspacing="0"
            cellpadding="0" border="0"
            role="presentation"
            width="100%" class="r9-o"
            style="table-layout: fixed; width: 100%; margin: 0;
            font-family: arial,
            helvetica, sans-serif;  
            text-align: left;">
            <tr>
                <td class=""
                    style="font-size: 0px; line-height: 0px; padding-bottom: 25px;">
                    <img
                        src="$1"
                        border="0"
                        class=""
                        style="
                        display: block;
                        width: 100%;
                        width: 100% !important;  
                        "
                    />
                </td>
            </tr>
        </table>
    </td>
</tr>`
