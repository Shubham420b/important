import { BindingScope, ContextTags, inject, injectable, Provider } from '@loopback/core';
import { ProviderBindings } from '../keys';
import { UEMap } from '../types';

const fs = require("fs");
  @injectable({
    scope: BindingScope.SINGLETON,
    tags: {[ContextTags.KEY]: ProviderBindings.UE_MAP},
  })
  export class UEMapProvider implements Provider<UEMap> {
    ueList: {[mac:string]: string}
    constructor() {
        this.ueList = {};
        this.initUE();
    }
  
    value(): UEMap {
        return {getUEName: this.getUEName}
    }
    getUEName = (mac: string): string =>{
        try {
            return this.ueList[mac.replace(/:/g, "").toLocaleLowerCase().slice(0, 6)] || 'Unknown'
        } catch (e) {
            console.error(e)
            return 'Unknown'
        }
    }
    private initUE = () => {
        fs.readFile("./src/util/oui.json", "utf8", (err: any, jsonString: any) => {
            if (err) {
                console.debug("Error reading file from disk:", err);
                return;
            }
            try {
                this.ueList = JSON.parse(jsonString);
                console.info("Loaded ueList");

            } catch (err) {
                console.error("Error parsing JSON string:", err);
            }
        });
    }
  }

