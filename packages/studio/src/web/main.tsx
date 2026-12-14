import { getBasePath } from './lib/base-path';
import { mountStudio } from './mount';
import { createStudioRouter } from './router';

const basePath = getBasePath();
mountStudio(createStudioRouter(undefined, basePath || undefined));
