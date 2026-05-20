/***
 * 
 * Email template
 * @file identity-unsubscribe.ts
 * @description Email template for unsubscribe 
 * @author Ajay Kumawat
 * @since 24 Feb 2022
 */
export function generateShastaUnSubscribeEmailTemplate(data: any) {
    let emailTemplate = `<!DOCTYPE html>
          <html lang="en">
          <head>
              <meta charset="UTF-8">
              <meta name="viewport" content="width=device-width, initial-scale=1.0">
              <meta http-equiv="X-UA-Compatible" content="ie=edge">
          </head>
          <body>
              
              <h1>Successfully Unsubscribed from Email Notifications</h1>
              <br/>
              <p>
              You will not receive any communication from Shasta Cloud. 
              <div>
              <a style="cursor: pointer;" href="`+ data.webHost + '/subscribe' + '?email=' + encodeURIComponent(data.email) + '&token=' + data.token + `">Click Here</a> 
              to subscribe again if this is done by mistake    
              </div>            
          </body>
          </html>`;

    return emailTemplate;
}

export function generateMspUnSubscribeEmailTemplate(data: any) {
    let emailTemplate = `<!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <meta http-equiv="X-UA-Compatible" content="ie=edge">
    </head>
    <body>
        
        <h1>Successfully Unsubscribed from Email Notifications</h1>
        <br/>
        <p>
        You will not receive any communication from ${data.commonText} Cloud. 
        <div>
        <a style="cursor: pointer;" href="`+ data.webHost + '/subscribe' + '?email=' + encodeURIComponent(data.email) + '&token=' + data.token + `">Click Here</a> 
        to subscribe again if this is done by mistake    
        </div>            
    </body>
    </html>`;

    return emailTemplate;
}