export function footerTemplate(data: {showEnvironment: boolean, environment: string, unSubscribeURL: string}){
   
    return `
    <tr>
        <td class="r12-c" align="center">
            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                <tr>
                    <td class="r17-i"
                        style="background-color: #ffffff; padding-bottom: 0px; padding-left: 20px; padding-right: 20px; padding-top: 0px;">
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

                                                    <tr>
                                                        <td class="r12-c" align="center">
                                                            <table cellspacing="0"
                                                                cellpadding="0" border="0"
                                                                role="presentation"
                                                                width="100%" class="r9-o"
                                                                style="table-layout: fixed; width: 100%; margin: 0;
                                                                    font-family: arial,
                                                                    helvetica, sans-serif; 
                                                                    text-align: left; ">

                                                                <tr>
                                                                ${data.showEnvironment ? `
                                                                    <td align="center"
                                                                        class="nl2go_class_11_grey"
                                                                        style="color: #3b3f44; font-family: Open Sans,Arial,Helvetica,sans-serif; font-size: 11px; font-weight: 300; padding-top: 20px; padding-bottom: 20px; ">
                                                                        <p
                                                                            style=" text-align: left;">
                                                                            Environment: ${data.environment}
                                                                        </p>
                                                                    </td>
                                                                `:''}
                                                                    
                                                                    <td align="center"
                                                                        class="nl2go_class_11_grey">
                                                                        <p
                                                                            style="font-family: Open Sans,Arial,Helvetica,sans-serif; font-size: 11px; font-weight: 300; 
                                                                            text-align: ${data.showEnvironment ? 'right' : 'center'}; padding-top: 20px; padding-bottom: 20px;">
                                                                            <a href="${data.unSubscribeURL}"
                                                                                style="color: #3b3f44; text-decoration: none;">Unsubscribe</a>
                                                                        </p>
                                                                    </td>
                                                                </tr>
                                                            </table>
                                                        </td>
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
    `
}