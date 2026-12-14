/** Photos of blog authors, from their GitHub profiles, in public/blog/authors. */
const authorAvatars: Record<string, string> = {
  "Anselm Eickhoff": "/blog/authors/anselm-eickhoff.jpg",
  "Joe Innes": "/blog/authors/joe-innes.jpg",
};

/** An author's name, after a small round photo when we have one. */
export function BlogAuthor({ name }: { name: string }) {
  const avatar = authorAvatars[name];
  return (
    <span className="blog-author">
      {avatar ? (
        // eslint-disable-next-line @next/next/no-img-element
        <img src={avatar} alt="" width={20} height={20} className="blog-author-avatar" />
      ) : null}
      {name}
    </span>
  );
}
