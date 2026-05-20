/***
 * 
 * Email template
 * @file identity-subscribe.ts
 * @description Email template for subscribe 
 * @author Ajay Kumawat
 * @since 24 Feb 2022
 */
export function generateShastaSubscribeEmailTemplate(data:any){
    let emailTemplate = `<!DOCTYPE html>
          <html lang="en">
          <head>
              <meta charset="UTF-8">
              <meta name="viewport" content="width=device-width, initial-scale=1.0">
              <meta http-equiv="X-UA-Compatible" content="ie=edge">
          </head>
          <body>
              
              <h1>Successfully Subscribed to Email Notifications</h1>
              <br/>
              <p>
              You will now receive email communication from Shasta Cloud. 
          </body>
          </html>`;
    
    return emailTemplate;
}

export function generateMspSubscribeEmailTemplate(data:any){
    let emailTemplate = `<!DOCTYPE html>
          <html lang="en">
          <head>
              <meta charset="UTF-8">
              <meta name="viewport" content="width=device-width, initial-scale=1.0">
              <meta http-equiv="X-UA-Compatible" content="ie=edge">
          </head>
          <body>
              
              <h1>Successfully Subscribed to Email Notifications</h1>
              <br/>
              <p>
              You will now receive email communication from ${data.commonText} Cloud. 
          </body>
          </html>`;
    
    return emailTemplate;
}