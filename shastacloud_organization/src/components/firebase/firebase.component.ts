import { Binding, BindingScope, Component, Constructor, ContextTags, injectable, LifeCycleObserver, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { FirebaseBindings } from "./keys";
import { FirebaseProvider } from "./providers";
import {  ConfigMap } from "./config";
import { NotificationHandler } from "./services/notification.service";


@injectable({tags: {[ContextTags.KEY]: FirebaseBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class FirebaseComponent implements Component{
    providers: any = {
        [FirebaseBindings.FIREBASE.key]: FirebaseProvider,
    }

    services: ServiceOrProviderClass[] = [
        NotificationHandler,
    ];
    bindings: Binding<any>[] = Object.keys(ConfigMap).map((key:string) => Binding.bind(key).to(ConfigMap[key]()));
    
}