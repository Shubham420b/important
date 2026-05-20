export function headerImageTemplate(data: {logo?: string, headerText: string, fontSize?: number}){
    const logo = `https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/email-templates/${data.logo || 'shasta-banner.png'}`;
    const fontSize = data.fontSize || 25

    var headerTextHtml = '';
    if(data.headerText != '') {
        headerTextHtml = `<p style="font-family: arial, helvetica, sans-serif; font-size:${fontSize}px; text-align: center; font-weight: 550; padding-top: 30px; color:black;">
        ${data.headerText}
    </p>`
    }
    return `
    <tr>
        <td class="r12-c" align="center">
            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                <tr>
                    <td class="r13-i"
                        style="background-color: #ffffff; padding-bottom: 0px; padding-top: 40px;">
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
                                                        <td class="r14-c" align="center">
                                                            <table cellspacing="0"
                                                                cellpadding="0" border="0"
                                                                role="presentation"
                                                                width="163" class="r15-o"
                                                                style="table-layout: fixed; width: 163px;">
                                                                <tr>
                                                                    <td class=""
                                                                        style="font-size: 0px; line-height: 0px;">
                                                                        <img src="${logo}"
                                                                            width="163"
                                                                            border="0"
                                                                            class=""
                                                                            style="display: block; width: 100%;">
                                                                    </td>
                                                                </tr>

                                                            </table>
                                                        </td>
                                                    </tr>
                                                </table>
                                                ${headerTextHtml}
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