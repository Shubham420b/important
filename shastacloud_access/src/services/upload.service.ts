import {injectable, BindingScope} from '@loopback/core';
import multer from 'multer';

@injectable({scope: BindingScope.SINGLETON})
export class UploadService {
  private storage = multer.memoryStorage();
  private uploader = multer({ storage: this.storage });

  getUploader() {
    return this.uploader;
  }
}
