import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { UtilBindings } from '../keys';
import { APIBaseClient, APIClientBindings } from '../../api-client';



@injectable({ tags: { [ContextTags.KEY]: UtilBindings.GOOGLE_API_HANDLER }, scope: BindingScope.SINGLETON })
export class GoogleAPIHandler {  
    constructor(
        @inject(APIClientBindings.BASE_CLIENT) public apiClient: APIBaseClient,
    ) {
    }

    describeAddress(address: string, fields: ('latitude' | 'longitude' | 'country' | 'timeZone')[] = []):Promise<{ latitude?: number; longitude?: number, country?: string, timeZone?: string } | null>{
        return new Promise(async(resolve, _) => {
            try{
                if(!address || !address.trim() || !fields){
                    resolve(null);
                }
                address = address.trim();
                const apiKey = process.env.GOOGLE_DYNAMIC_API_KEY;
                const url = `${process.env.GOOGLE_MAPS_API_URL}/geocode/json?address=${encodeURIComponent(
                  address
                )}&key=${apiKey}`;
                const addressResult = await this.apiClient.callAPI({method: 'GET', url, requestTimeoutMS: 10000})
                
                if( addressResult.error || 
                    addressResult?.data?.status != "OK" ||
                    !addressResult?.data?.results.length
                ){
                    return resolve(null);
                }
                const result = addressResult.data?.results[0];
    
                const payload: any = {};
                if(fields.includes('latitude')){
                    payload.latitude = result.geometry.location?.lat;
                }
                if(fields.includes('longitude')){
                    payload.longitude = result.geometry.location?.lng;
                }
                if(fields.includes('country')){
                    const addressComponents = result.address_components;
                    for (const component of addressComponents) {
                      if (component.types.includes('country')) {
                        payload.country = component.short_name; 
                        break;
                      }
                    }
                }
                if(fields.includes('timeZone')){
                    const timeZoneRes = await this.describeTimezoneAddress(result.geometry.location?.lat, result.geometry.location?.lng)
                    payload.timeZone = timeZoneRes?.timeZone ?? '';
                }
                resolve(payload);
            }catch(err){
                resolve(null);
            }
            

        })
      
    }
    describeTimezoneAddress(latitude: number, longitude: number):Promise<{ timeZone?: string } | null>{
        return new Promise(async(resolve, _) => {
            try{
                if(latitude == undefined || longitude == undefined){
                    resolve(null);
                }
                const apiKey = process.env.GOOGLE_STATIC_API_KEY;
                const url = `${process.env.GOOGLE_MAPS_API_URL}/timezone/json?location=${encodeURIComponent(
                    latitude+','+longitude
                )}&key=${apiKey}&timestamp=${Math.floor(new Date().getTime()/1000)}`;
                const addressResult = await this.apiClient.callAPI({method: 'GET', url, requestTimeoutMS: 10000})
                
                if( addressResult.error || 
                    addressResult?.data?.status != "OK"
                ){
                    return resolve(null);
                }
                resolve({timeZone: addressResult.data?.timeZoneId});
            }catch(err){
                resolve(null);
            }

        })
      
    }
}
    