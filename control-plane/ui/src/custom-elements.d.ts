import type React from 'react'
import type { FalkorDBCanvas } from '@falkordb/canvas'
declare module 'react' {
  namespace JSX {
    interface IntrinsicElements {
      'falkordb-canvas': React.DetailedHTMLProps<
        React.HTMLAttributes<FalkorDBCanvas>,
        FalkorDBCanvas
      >
    }
  }
}
