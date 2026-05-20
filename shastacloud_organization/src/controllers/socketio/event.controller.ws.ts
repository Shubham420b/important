/***
 * 
 * Controller class for event
 * @file event.controller.ws.ts
 * @description event controller.
 * @author Ajay Kumawat
 * @since 27 July 2022
 */
import {ws} from '../../websockets/decorators/websocket.decorator';


@ws({ name: 'eventNsp', namespace: `/${process.env.WEB_SOCKET_NAMESPACE}`  })
export class EventControllerWs {
  constructor(
  ) {}
}

