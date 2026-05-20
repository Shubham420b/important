// Copyright IBM Corp. and LoopBack contributors 2020. All Rights Reserved.
// Node module: @loopback/example-file-transfer
// This file is licensed under the MIT License.
// License text available at https://opensource.org/licenses/MIT

import {
    BindingKey,
    BindingScope,
    config,
    ContextTags,
    injectable,
    Provider,
  } from '@loopback/core';
  import multer from 'multer';
import { MulterUploader } from '../types';
import { ProviderBindings } from '../keys';


  /**
   * A provider to return an `Express` request handler from `multer` middleware
   */
  @injectable({
    scope: BindingScope.TRANSIENT,
    tags: {[ContextTags.KEY]: ProviderBindings.MULTER_UPLOADER},
  })
  export class MulterUploaderProvider implements Provider<MulterUploader> {
    constructor(@config() private options: multer.Options = {}) {
      if (!this.options.storage) {
        // Default to in-memory storage
        this.options.storage = multer.memoryStorage();
        this.options.limits = {
            fileSize: 10 * 1024 * 1024, // limit file size to 10MB
          }
      }
    }
  
    value(): MulterUploader {

      return multer(this.options).single('file');
    }
  }