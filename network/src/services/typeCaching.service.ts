/***
 *
 * Service class for InfraTypeId caching
 * @file typeCaching.service.ts
 * @description Service class for InfraTypeId Map.
 * @author Parth Patel
 * @since 13th March 2023
 */
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool/dist";
import {CATEGORY_ALL, CATEGORY_AP, CATEGORY_SWITCH} from '../constants';

import {InfraType, NetworkType} from "../models";
import {InfraTypeRepository, NetworkTypeRepository} from "../repositories";
import {BaseLogger} from '../logging';

export class TypeCaching<T> extends BaseLogger {
  typeMap = new Map();
  keyName: string;
  fill: Boolean;
  constructor(
    method: string = "GET",
    identifier: string = "",
    url: string = "URL/"
  ) {
    super({method, identifier, url});
    this.fill = false;
  }
  async getArray(data: number[]) {
    if (!data || !(Array.isArray(data) && data.length)) {
      return [];
    }
    const {results, errors} = await PromisePool.withConcurrency(
      Math.min(10, data.length)
    )
      .for(data)
      .process(async (typeId: number) => {
        let type = await this.get(typeId);
        return type;
      });
    return results.filter((item: any) => item != undefined);
  }
  async get(typeId: number) {
    try {
      if (!typeId || typeof typeId != "number") {
        return undefined;
      }
      const value: T | undefined = this.typeMap.get(typeId);
      if (!value || value == undefined || value == null) {
        return this._add(typeId);
      } else {
        return value;
      }
    } catch (e) {
      this.error(`get: [${typeId}]Error: ${e}`);
      return undefined;
    }
  }

  async _add(typeId: number): Promise<T | undefined> {
    return undefined;
  }
}

export class InfraTypeCaching extends TypeCaching<InfraType> {
  infraCategoryMap = new Map()
  constructor(
    @repository(InfraTypeRepository)
    public typeRepository: InfraTypeRepository
  ) {
    super("infratype", "InfraTypeCaching", "URL//");
    this.keyName = "infraTypeId";
    this.init();
  }
  async init(){
    this.info(`init: fetching all the infra types and storing them in the map`);
    const allInfraTypes = await this.typeRepository.find();

    this.typeMap = new Map([
      ...this.typeMap,
      ...new Map(allInfraTypes.map((obj: any) => [obj[this.keyName], obj])),
    ]);

    var apInfraType = [] as number[];
    var switchInfraType = [] as number[];
    var allTypes = [] as number[];

    allInfraTypes.map((type:any) => {
        if(type.infraCategory==1){
          apInfraType.push(type.infraTypeId);
        }
        else if(type.infraCategory==2){
          switchInfraType.push(type.infraTypeId);
        }
        allTypes.push(type.infraTypeId);
    })

    this.info(`init: InfraType for APs are : ${JSON.stringify(apInfraType)}`);
    this.info(`init: InfraType for Switchs are : ${JSON.stringify(switchInfraType)}`);

    this.infraCategoryMap.set(CATEGORY_AP,apInfraType);
    this.infraCategoryMap.set(CATEGORY_SWITCH,switchInfraType);
    this.infraCategoryMap.set(CATEGORY_ALL,allTypes);

    this.info(`init: Value of InfraCategoryMap is : ${JSON.stringify(Array.from(this.infraCategoryMap.values()))}`);
    this.info(`init: Value of TypeMap is : ${JSON.stringify(Array.from(this.typeMap.values()))}`);
  }
  async getInfraTypes(category:string){

    this.info(`get: Fetching infra types for category: ${category}`);

    if(category==CATEGORY_SWITCH){
      const allInfraTypes = await this.typeRepository.find({where: {infraCategory: 2}});

      var switchInfraType = [] as number[];

      allInfraTypes.map((type:any) => {
        switchInfraType.push(type.infraTypeId);
      })

      this.infraCategoryMap.set(CATEGORY_SWITCH,switchInfraType);

      this.info(`get: ${CATEGORY_SWITCH} Types : ${JSON.stringify(switchInfraType)}`);
      return switchInfraType;
    }
    else if(category==CATEGORY_AP){
      const allInfraTypes = await this.typeRepository.find({where: {infraCategory: 1}});

      var apInfraType = [] as number[];

      allInfraTypes.map((type:any) => {
        apInfraType.push(type.infraTypeId);
      })

      this.infraCategoryMap.set(CATEGORY_AP,apInfraType);
      this.info(`get: ${CATEGORY_AP} Types : ${JSON.stringify(apInfraType)}`);
      return apInfraType;
    }
    else if(category==CATEGORY_ALL){
      const allInfraTypes = await this.typeRepository.find();

      var allTypes = [] as number[];

      allInfraTypes.map((type:any) => {
        allTypes.push(type.infraTypeId);
      })

      this.infraCategoryMap.set(CATEGORY_ALL,allTypes);
      this.info(`get: ${CATEGORY_ALL} Infra Types : ${JSON.stringify(allTypes)}`);
      return allTypes;
    }

  }
  async getCategory(infraTypeId: number) {
    try {
        if (!infraTypeId || typeof infraTypeId != 'number') {
            return undefined
        }
        const AP = this.infraCategoryMap.get(CATEGORY_AP);
        const Switch = this.infraCategoryMap.get(CATEGORY_SWITCH);

        if(AP.includes(infraTypeId)){
            return CATEGORY_AP
        }
        else if(Switch.includes(infraTypeId)){
            return CATEGORY_SWITCH
        }else{
          const value:any = this._add(infraTypeId)
          if(value.infraCategory == 1)
              return CATEGORY_AP;
          else
              return CATEGORY_SWITCH;

      }

    } catch (e) {

        this.error(`get: [${infraTypeId}]Error: ${e}`)
        return undefined
    }
  }
  async _add(typeId: number) {
    try {
      if (!typeId || typeof typeId != "number") {
        return undefined;
      }
      const value: InfraType | undefined = await this.typeRepository.findById(
        typeId
      );
      if (!value || value == undefined || value == null) {
        return undefined;
      } else {
        this.info(
          `_add: returning from db: [${typeId}] value: ${JSON.stringify(value)}`
        );
        this.typeMap.set(typeId, value);

        let category:any = this.infraCategoryMap.get(CATEGORY_ALL);
        category.push(typeId);
        this.debug(`_add: Inserting into ALL Category ${JSON.stringify(category)}`);
        this.infraCategoryMap.set(CATEGORY_ALL, category);

        if( value.infraCategory == 1 ){
          let category:any = this.infraCategoryMap.get(CATEGORY_AP);
          category.push(typeId);
          this.debug(`_add: Inserting into AP Category ${JSON.stringify(category)}`);
          this.infraCategoryMap.set(CATEGORY_AP, category);
        }else if(value.infraCategory == 2){
            let category:any = this.infraCategoryMap.get(CATEGORY_SWITCH);
            category.push(typeId);
            this.debug(`_add: Inserting into Switch Category ${JSON.stringify(category)}`);
            this.infraCategoryMap.set(CATEGORY_SWITCH, category);
        }

        return value;
      }
    } catch (e) {
      this.error(`_add: [${typeId}] Error: ${e}`);
      return undefined;
    }
  }

  async _del(infraTypeId: number) {
    try {
        if (!infraTypeId || typeof infraTypeId != 'number') {
            return undefined
        }
        const value = await global.infraTypeCache.get(infraTypeId);
        if (!value || value == undefined || value == null) {
            return undefined
        } else {
            this.info(`_del: returning from db: [${infraTypeId}] value: ${JSON.stringify(value)}`)
            this.typeMap.delete(infraTypeId)
            if(value.infraCategory==1){
                this.infraCategoryMap.set(CATEGORY_AP, this.infraCategoryMap.get(CATEGORY_AP).filter((id:any) => id != infraTypeId))
            }else if(value.infraCategory== 2){
                this.infraCategoryMap.set(CATEGORY_SWITCH, this.infraCategoryMap.get(CATEGORY_SWITCH).filter((id:any) => id != infraTypeId))
            }
            return value
        }
    } catch (e) {
        this.error(`_del: [${infraTypeId}]Error: ${e}`)
        return undefined
    }
  }

  async listAll() {
    try {
      if (this.fill == true) {
        return Array.from(this.typeMap.values());
      }
      const value: InfraType[] | undefined = await this.typeRepository.find();
      if (!value || (value && Array.isArray(value) && !value.length)) {
        return [];
      }
      this.typeMap = new Map([
        ...this.typeMap,
        ...new Map(value.map((obj: any) => [obj[this.keyName], obj])),
      ]);
      this.fill = true;
      this.info(`listAll: returning from db: value: ${JSON.stringify(value)}`);
      return value;
    } catch (e) {
      this.error(`listAll: Error: ${e}`);
      return [];
    }
  }
}
export class NetworkTypeCaching extends TypeCaching<NetworkType> {
  constructor(
    @repository(NetworkTypeRepository)
    public typeRepository: NetworkTypeRepository
  ) {
    super("networktype", "NetworkTypeCaching", "URL//");
    this.keyName = "networkTypeId";
  }
  async _add(typeId: number) {
    try {
      if (!typeId || typeof typeId != "number") {
        return undefined;
      }
      const value: NetworkType | undefined = await this.typeRepository.findById(
        typeId
      );
      if (!value || value == undefined || value == null) {
        return undefined;
      } else {
        this.info(
          `_add: returning from db: [${typeId}] value: ${JSON.stringify(value)}`
        );
        this.typeMap.set(typeId, value);
        return value;
      }
    } catch (e) {
      this.error(`_add: [${typeId}] Error: ${e}`);
      return undefined;
    }
  }
  async listAll() {
    try {
      if (this.fill == true) {
        return Array.from(this.typeMap.values());
      }
      const value: NetworkType[] | undefined = await this.typeRepository.find();
      if (!value || (value && Array.isArray(value) && !value.length)) {
        return [];
      }
      this.typeMap = new Map([
        ...this.typeMap,
        ...new Map(value.map((obj: any) => [obj[this.keyName], obj])),
      ]);
      this.fill = true;
      this.info(`listAll: returning from db: value: ${JSON.stringify(value)}`);
      return value;
    } catch (e) {
      this.error(`listAll: Error: ${e}`);
      return [];
    }
  }
  async isPassphrase(typeId: number) {
    try {
      const list: any = await this.listAll()
      if (!list.length) {
        return false
      }
      const value: NetworkType | undefined = list.filter((item: NetworkType) => item[this.keyName] == typeId)
      if (!value || (value && Array.isArray(value) && !value.length)) {
        return false
      }
      return value[0]?.networkTypeName?.toLocaleLowerCase() == 'passphrase'
    } catch (e) {
      this.error(`isPassphrase: Error: ${e}`);
      return false;
    }
  }
  async isPublic(typeId: number) {
    try {
      const list: any = await this.listAll()
      if (!list.length) {
        return false
      }
      const value: NetworkType | undefined = list.filter((item: NetworkType) => item[this.keyName] == typeId)
      if (!value || (value && Array.isArray(value) && !value.length)) {
        return false
      }
      return value[0]?.networkTypeName?.toLocaleLowerCase() == 'public'
    } catch (e) {
      this.error(`isPublic: Error: ${e}`);
      return false;
    }
  }
  async isPublicAAAMacAuth(typeId: number) {
    try {
      const list: any = await this.listAll()
      if (!list.length) {
        return false
      }
      const value: NetworkType | undefined = list.filter((item: NetworkType) => item[this.keyName] == typeId)
      if (!value || (value && Array.isArray(value) && !value.length)) {
        return false
      }
      return value[0]?.networkTypeName?.toLocaleLowerCase() == 'public (aaa mac auth)'
    } catch (e) {
      this.error(`isPublicAAAMacAuth: Error: ${e}`);
      return false;
    }
  }
  async isMPSK(typeId: number) {
    try {
      const list: any = await this.listAll()
      if (!list.length) {
        return false
      }
      const value: NetworkType | undefined = list.filter((item: NetworkType) => item[this.keyName] == typeId)

      if (!value || (value && Array.isArray(value) && !value.length)) {
        return false
      }
      return value[0]?.networkTypeName?.toLocaleLowerCase() == 'mpsk'
    } catch (e) {
      this.error(`isMPSK: Error: ${e}`);
      return false;
    }
  }

  async isEnterprise_AAA(typeId: number) {
    try {
      const list: any = await this.listAll()
      if (!list.length) {
        return false
      }
      const value: NetworkType | undefined = list.filter((item: NetworkType) => item[this.keyName] == typeId)
      if (!value || (value && Array.isArray(value) && !value.length)) {
        return false
      }
      return value[0]?.networkTypeName?.toLocaleLowerCase() == 'enterprise aaa'
    } catch (e) {
      this.error(`isEnterprise_AAA: Error: ${e}`);
      return false;
    }
  }


}
