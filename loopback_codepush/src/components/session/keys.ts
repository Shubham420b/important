import { BindingKey } from "@loopback/core";
import { SessionComponent } from "./session.component";
import { SessionManager } from "./services";
import { SessionMap } from "./types";

export namespace SessionBindings {
    export const COMPONENT = BindingKey.create<SessionComponent>('components.SessionComponent');
    export const SESSION_MAP = BindingKey.create<SessionMap>('session.SessionMap')
    export const SESSION_MANAGER = BindingKey.create<SessionManager>('session.SessionManager')
}
