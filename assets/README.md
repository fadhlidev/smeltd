# smeltd Brand & Icon Asset Kit

Vector-first brand identity, application icons, monogram, monochrome variants, and Open Graph card for **smeltd**.

## Color Tokens

| Role | Name | Hex |
| --- | --- | --- |
| Primary Accent | Molten Orange | `#F97316` |
| Secondary Glow | Molten Amber | `#F59E0B` |
| Dark Surface / Light-Mode Vessel | Charcoal | `#1C1917` |
| Light-Mode Rim Accent | Slate | `#334155` |
| Dark-Mode Vessel | Light Steel / Light Slate | `#E2E8F0` / `#94A3B8` |

> **App Icon Palette:** Strictly 3 colors (`#1C1917`, `#F97316`, `#F59E0B`) with a ≥12.5% safe margin inside a rounded-square squircle.

## Asset Manifest

- **Horizontal Logos (`svg/logo/`)**
  - `smeltd-logo-light.svg` / `smeltd-logo-light-transparent.svg`
  - `smeltd-logo-dark.svg` / `smeltd-logo-dark-transparent.svg`
  - `smeltd-logo-mono-black.svg` / `smeltd-logo-mono-white.svg`
- **Symbol & App Icon (`svg/symbol/`)**
  - `smeltd-symbol-light.svg` / `smeltd-symbol-light-transparent.svg`
  - `smeltd-symbol-dark.svg` / `smeltd-symbol-dark-transparent.svg`
  - `smeltd-app-icon.svg` (512×512 squircle, 3 colors max)
  - `smeltd-symbol-mono-black.svg` / `smeltd-symbol-mono-black-transparent.svg`
  - `smeltd-symbol-mono-white.svg` / `smeltd-symbol-mono-white-transparent.svg`
- **Monogram (`svg/monogram/`)**
  - `smeltd-monogram.svg` (bold lowercase `"s"` stream with 2 node dots)
  - `smeltd-monogram-badge.svg` (512×512 charcoal squircle badge)
  - `smeltd-monogram-mono-black.svg` / `-transparent.svg`
  - `smeltd-monogram-mono-white.svg` / `-transparent.svg`
- **Web & PWA Icons (`icons/`)**
  - `favicon.svg`
  - `favicon.ico` (multi-size 16×16, 32×32, 48×48)
  - `favicon-16x16.png`, `favicon-32x32.png`, `favicon-48x48.png`
  - `apple-touch-icon.png` (180×180 opaque `#1C1917` background)
  - `icon-192.png`, `icon-512.png`, `icon-maskable-512.png`
- **Monochrome Rasters (`monochrome/`)**
  - `smeltd-symbol-black-on-white-512.png`
  - `smeltd-symbol-white-on-black-512.png`
- **Social Card (`social/`)**
  - `og-image.svg` / `og-image.png` (1200×630)
- **Visual Previews (`preview/`)**
  - `brand-sheet.png`, `preview.html`

## Integration Snippets

### HTML `<head>`

```html
<link rel="icon" href="/favicon.ico" sizes="48x48" />
<link rel="icon" href="/favicon.svg" type="image/svg+xml" />
<link rel="apple-touch-icon" href="/apple-touch-icon.png" />
<link rel="manifest" href="/manifest.webmanifest" />

<meta property="og:image" content="https://example.com/og-image.png" />
<meta property="og:image:width" content="1200" />
<meta property="og:image:height" content="630" />
<meta name="twitter:card" content="summary_large_image" />
<meta name="twitter:image" content="https://example.com/og-image.png" />
```

### `manifest.webmanifest`

```json
{
  "name": "smeltd",
  "short_name": "smeltd",
  "theme_color": "#1C1917",
  "background_color": "#1C1917",
  "icons": [
    { "src": "/icon-192.png", "sizes": "192x192", "type": "image/png" },
    { "src": "/icon-512.png", "sizes": "512x512", "type": "image/png" },
    { "src": "/icon-maskable-512.png", "sizes": "512x512", "type": "image/png", "purpose": "maskable" }
  ]
}
```
